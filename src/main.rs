use std::{sync::Arc, time::Duration};

use anyhow::Context;
use goipd::{
    api::{AppState, router},
    config::Config,
    db::Db,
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

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("goipd=info,tower_http=info")),
        )
        .json()
        .init();
    let simulation_enabled = parse_simulation_flag()?;
    let mut loaded_config = Config::load().context("invalid configuration")?;
    if simulation_enabled {
        simulation::configure(&mut loaded_config).context("invalid simulation configuration")?;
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
    let app = router(AppState {
        config: config.clone(),
        db: db.clone(),
        metrics: metrics.clone(),
    });
    let server_cancel = cancel.clone();
    tasks.spawn(async move {
        axum::serve(tcp, app)
            .with_graceful_shutdown(server_cancel.cancelled_owned())
            .await
    });
    info!(http=%config.http_bind,udp=%config.udp_bind,"goipd started");

    tokio::select! {
        _=shutdown_signal()=>info!("shutdown requested"),
        Some(result)=tasks.join_next()=>match result { Ok(Ok(()))=>error!("service task stopped unexpectedly"),Ok(Err(e))=>error!(error=%e,"service task failed"),Err(e)=>error!(error=%e,"service task panicked") }
    }
    cancel.cancel();
    let grace = Duration::from_secs(config.shutdown_grace_seconds);
    if tokio::time::timeout(grace, async { while tasks.join_next().await.is_some() {} })
        .await
        .is_err()
    {
        error!("graceful shutdown timed out");
        tasks.abort_all();
    }
    Ok(())
}

fn parse_simulation_flag() -> anyhow::Result<bool> {
    let mut enabled = false;
    for argument in std::env::args().skip(1) {
        match argument.as_str() {
            "--simulate" => enabled = true,
            "--help" | "-h" => {
                println!(
                    "goipd {}\n\nUsage: goipd [--simulate]\n\n  --simulate  Run loopback GOIP UDP/HTTP emulators and register the `simulator` gateway",
                    env!("CARGO_PKG_VERSION")
                );
                std::process::exit(0);
            }
            _ => anyhow::bail!("unknown argument {argument}; use --help for usage"),
        }
    }
    Ok(enabled)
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
