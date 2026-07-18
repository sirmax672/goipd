use std::{path::PathBuf, sync::Arc, sync::atomic::Ordering, time::Duration};

use anyhow::Context;
use goipd::{
    api::{AppState, api_router, management_router, router},
    config::Config,
    db::Db,
    maintenance,
    metrics::Metrics,
    runtime::{run_job_worker, run_udp_listener},
    simulation::{self, Simulator},
    webhook,
};
use tokio::{
    net::{TcpListener, UdpSocket},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

enum Command {
    Run { simulation: bool },
    CheckConfig,
    Backup { output: Option<PathBuf> },
    Healthcheck { url: String },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let command = parse_command()?;
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("goipd=info,tower_http=info")),
        )
        .json()
        .init();
    match command {
        Command::Run { simulation } => run_service(simulation).await,
        Command::CheckConfig => {
            let config = Config::load().context("invalid configuration")?;
            config
                .validate_production()
                .context("production validation failed")?;
            println!("configuration is valid");
            Ok(())
        }
        Command::Backup { output } => {
            let config = Config::load().context("invalid configuration")?;
            config
                .validate_production()
                .context("production validation failed")?;
            let db = Db::connect_for_backup(&config.database_path, config.webhooks.len())
                .await
                .context("database initialization failed")?;
            let directory = output
                .or(config.maintenance.backup_directory)
                .context("backup directory is not configured; pass --output")?;
            let path = db.backup(&directory).await.context("backup failed")?;
            println!("{}", path.display());
            Ok(())
        }
        Command::Healthcheck { url } => {
            let response = reqwest::Client::builder()
                .timeout(Duration::from_secs(3))
                .build()?
                .get(url)
                .send()
                .await?;
            anyhow::ensure!(
                response.status().is_success(),
                "health check returned {}",
                response.status()
            );
            Ok(())
        }
    }
}

async fn run_service(simulation_enabled: bool) -> anyhow::Result<()> {
    let mut loaded_config = Config::load().context("invalid configuration")?;
    if simulation_enabled {
        simulation::configure(&mut loaded_config).context("invalid simulation configuration")?;
    } else {
        loaded_config
            .validate_production()
            .context("production validation failed")?;
    }
    let config = Arc::new(loaded_config);
    let db = Db::connect(&config.database_path, config.webhooks.len())
        .await
        .context("database initialization failed")?;
    let metrics = Arc::new(Metrics::default());
    let udp = UdpSocket::bind(config.udp_bind)
        .await
        .context("cannot bind GOIP UDP listener")?;
    let tcp = TcpListener::bind(config.http_bind)
        .await
        .context("cannot bind HTTP listener")?;
    let management_tcp = if let Some(address) = config.management_bind {
        Some(
            TcpListener::bind(address)
                .await
                .context("cannot bind management listener")?,
        )
    } else {
        None
    };
    let simulator = if simulation_enabled {
        Some(
            Simulator::bind()
                .await
                .context("cannot bind GOIP simulators")?,
        )
    } else {
        None
    };
    let cancel = CancellationToken::new();
    let mut tasks = JoinSet::new();
    tasks.spawn(run_udp_listener(
        udp,
        config.clone(),
        db.clone(),
        metrics.clone(),
        cancel.child_token(),
    ));
    if let Some(simulator) = simulator {
        let simulation_cancel = cancel.child_token();
        let target = simulation::event_target(config.udp_bind);
        tasks.spawn(async move { simulator.run(target, simulation_cancel).await });
    }
    let (worker_config, worker_db, worker_metrics, worker_cancel) = (
        config.clone(),
        db.clone(),
        metrics.clone(),
        cancel.child_token(),
    );
    tasks.spawn(async move {
        run_job_worker(worker_config, worker_db, worker_metrics, worker_cancel).await;
        Ok::<(), std::io::Error>(())
    });
    let (webhook_config, webhook_db, webhook_metrics, webhook_cancel) = (
        config.clone(),
        db.clone(),
        metrics.clone(),
        cancel.child_token(),
    );
    tasks.spawn(async move {
        webhook::run(webhook_config, webhook_db, webhook_metrics, webhook_cancel).await;
        Ok::<(), std::io::Error>(())
    });
    let (maintenance_config, maintenance_db, maintenance_metrics, maintenance_cancel) = (
        config.clone(),
        db.clone(),
        metrics.clone(),
        cancel.child_token(),
    );
    tasks.spawn(async move {
        maintenance::run(
            maintenance_config,
            maintenance_db,
            maintenance_metrics,
            maintenance_cancel,
        )
        .await;
        Ok::<(), std::io::Error>(())
    });
    let state = AppState {
        config: config.clone(),
        db: db.clone(),
        metrics: metrics.clone(),
    };
    let app = if management_tcp.is_some() {
        api_router(state.clone())
    } else {
        router(state.clone())
    };
    let server_cancel = cancel.clone();
    tasks.spawn(async move {
        axum::serve(tcp, app)
            .with_graceful_shutdown(server_cancel.cancelled_owned())
            .await
    });
    if let Some(listener) = management_tcp {
        let management_cancel = cancel.clone();
        tasks.spawn(async move {
            axum::serve(listener, management_router(state))
                .with_graceful_shutdown(management_cancel.cancelled_owned())
                .await
        });
    }
    info!(
        version=env!("CARGO_PKG_VERSION"),
        revision=option_env!("GOIPD_BUILD_REVISION").unwrap_or("unknown"),
        http=%config.http_bind,
        management=?config.management_bind,
        udp=%config.udp_bind,
        "goipd started"
    );

    let failure = tokio::select! {
        _ = shutdown_signal() => {
            info!("shutdown requested");
            None
        },
        Some(result) = tasks.join_next() => {
            metrics.critical_tasks_healthy.store(false, Ordering::Relaxed);
            Some(match result {
                Ok(Ok(())) => "service task stopped unexpectedly".to_string(),
                Ok(Err(error)) => format!("service task failed: {error}"),
                Err(error) => format!("service task panicked: {error}"),
            })
        }
    };
    cancel.cancel();
    let grace = Duration::from_secs(config.shutdown_grace_seconds);
    if tokio::time::timeout(grace, async { while tasks.join_next().await.is_some() {} })
        .await
        .is_err()
    {
        error!("graceful shutdown timed out");
        tasks.abort_all();
    }
    if let Some(message) = failure {
        anyhow::bail!(message);
    }
    Ok(())
}

fn parse_command() -> anyhow::Result<Command> {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    if arguments.is_empty() {
        return Ok(Command::Run { simulation: false });
    }
    match arguments[0].as_str() {
        "--simulate" if arguments.len() == 1 => Ok(Command::Run { simulation: true }),
        "check-config" if arguments.len() == 1 => Ok(Command::CheckConfig),
        "backup" => {
            let output = match arguments.as_slice() {
                [_] => None,
                [_, flag, path] if flag == "--output" => Some(PathBuf::from(path)),
                _ => anyhow::bail!("usage: goipd backup [--output DIRECTORY]"),
            };
            Ok(Command::Backup { output })
        }
        "healthcheck" => {
            let url = match arguments.as_slice() {
                [_] => "http://127.0.0.1:9090/health/ready".to_string(),
                [_, flag, url] if flag == "--url" => url.clone(),
                _ => anyhow::bail!("usage: goipd healthcheck [--url URL]"),
            };
            Ok(Command::Healthcheck { url })
        }
        "--version" | "-V" if arguments.len() == 1 => {
            println!("goipd {}", env!("CARGO_PKG_VERSION"));
            std::process::exit(0);
        }
        "--help" | "-h" if arguments.len() == 1 => {
            println!(
                "goipd {}\n\nUsage:\n  goipd [--simulate]\n  goipd check-config\n  goipd backup [--output DIRECTORY]\n  goipd healthcheck [--url URL]",
                env!("CARGO_PKG_VERSION")
            );
            std::process::exit(0);
        }
        argument => anyhow::bail!("unknown argument {argument}; use --help for usage"),
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! { _=tokio::signal::ctrl_c()=>{}, _=terminate.recv()=>{} }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c()
        .await
        .expect("install Ctrl-C handler");
}
