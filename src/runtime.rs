use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use secrecy::ExposeSecret;
use serde_json::json;
use subtle::ConstantTimeEq;
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::{
    config::Config,
    db::Db,
    error::Error,
    metrics::Metrics,
    protocol::{GoipEvent, ParsedPacket},
    transport,
};

pub async fn run_udp_listener(
    socket: UdpSocket,
    config: Arc<Config>,
    db: Db,
    metrics: Arc<Metrics>,
    cancel: CancellationToken,
) -> std::io::Result<()> {
    info!(address=%config.udp_bind,"GOIP UDP listener ready");
    let mut buffer = [0_u8; 65_535];
    loop {
        let (size, source) = tokio::select! { _ = cancel.cancelled() => return Ok(()), result = socket.recv_from(&mut buffer) => result? };
        metrics.packets.fetch_add(1, Ordering::Relaxed);
        let packet = match ParsedPacket::parse(&buffer[..size]) {
            Ok(v) => v,
            Err(e) => {
                warn!(source=%source,error=%e,"discarding malformed GOIP packet");
                continue;
            }
        };
        let Some(id) = packet.gateway_id() else {
            metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
            warn!(source=%source,"packet has no gateway id");
            continue;
        };
        let Some(gateway) = config.incoming_gateway(id, source.ip()) else {
            metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
            warn!(source=%source,gateway_id=id,"unknown gateway or source");
            continue;
        };
        let authenticated = packet
            .password()
            .map(|provided| {
                provided
                    .as_bytes()
                    .ct_eq(gateway.event_password.expose_secret().as_bytes())
                    .into()
            })
            .unwrap_or(false);
        if !authenticated {
            metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
            warn!(source=%source,gateway=%gateway.name,"invalid gateway password");
            continue;
        }
        let receipt_key = match &packet.event {
            GoipEvent::Receive(receipt) => receipt.sequence.map(|sequence| {
                json!([gateway.id, sequence, receipt.source_number, receipt.message]).to_string()
            }),
            _ => None,
        };
        let data = json!({"source":source.to_string(),"raw":packet.raw,"message":packet.event});
        if let Err(e) = db
            .publish_gateway_event_with_receipt(
                packet.event_type(),
                &gateway.name,
                None,
                data,
                receipt_key.as_deref(),
            )
            .await
        {
            error!(error=%e,"cannot persist gateway event");
            continue;
        }
        if let Some(ack) = packet.ack(gateway.keepalive_ack)
            && let Err(e) = socket.send_to(ack.as_bytes(), source).await
        {
            error!(error=%e,source=%source,"cannot send ACK");
        }
    }
}

pub async fn run_job_worker(
    config: Arc<Config>,
    db: Db,
    metrics: Arc<Metrics>,
    cancel: CancellationToken,
) {
    loop {
        if cancel.is_cancelled() {
            return;
        }
        match db.claim_job().await {
            Ok(Some(job)) => {
                let result = match config.gateway(&job.gateway) {
                    Some(gateway) => transport::send(&job, gateway).await,
                    None => Err(crate::error::Error::Validation(
                        "configured gateway was removed".into(),
                    )),
                };
                match result {
                    Ok(response) => {
                        metrics.jobs_sent.fetch_add(1, Ordering::Relaxed);
                        if let Err(e) = db.finish_job(&job, response).await {
                            error!(job_id=%job.id,error=%e,"cannot finish job");
                        }
                    }
                    Err(e @ Error::SendUncertain(_)) => {
                        warn!(job_id=%job.id,error=%e,"SMS outcome is uncertain");
                        if let Err(db_error) = db.mark_job_uncertain(&job, e.to_string()).await {
                            error!(job_id=%job.id,error=%db_error,"cannot record uncertain SMS outcome");
                        }
                    }
                    Err(e) => {
                        metrics.jobs_failed.fetch_add(1, Ordering::Relaxed);
                        warn!(job_id=%job.id,error=%e,"send job failed");
                        if let Err(db_error) = db.fail_job(&job, e.to_string()).await {
                            error!(job_id=%job.id,error=%db_error,"cannot fail job");
                        }
                    }
                }
            }
            Ok(None) => {
                tokio::select! { _ = cancel.cancelled() => return, _ = tokio::time::sleep(Duration::from_millis(200)) => {} }
            }
            Err(e) => {
                error!(error=%e,"cannot claim job");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{GatewayConfig, LineConfig, MaintenanceConfig, WebhookConfig};
    use secrecy::SecretString;
    use std::{net::IpAddr, path::PathBuf, sync::atomic::Ordering};
    use tempfile::tempdir;
    use tokio::time::{Duration, timeout};

    fn test_config(path: PathBuf, udp_bind: std::net::SocketAddr) -> Config {
        Config {
            http_bind: "127.0.0.1:0".parse().unwrap(),
            udp_bind,
            management_bind: None,
            database_path: path,
            api_token: SecretString::from("token"),
            queue_limit: 10,
            shutdown_grace_seconds: 1,
            http_timeout_seconds: 15,
            http_concurrency_limit: 10,
            maintenance: MaintenanceConfig::default(),
            gateways: vec![GatewayConfig {
                name: "office".into(),
                id: "c1".into(),
                host: "127.0.0.1".into(),
                http_base_url: None,
                event_password: SecretString::from("event-pass"),
                keepalive_ack: Default::default(),
                allowed_sources: vec!["127.0.0.1".parse::<IpAddr>().unwrap()],
                http_login: None,
                http_password: None,
                timeout_seconds: 1,
                status_poll_attempts: 1,
                lines: vec![LineConfig {
                    number: 1,
                    udp_port: Some(9991),
                    udp_password: Some("send-pass".into()),
                    http_enabled: false,
                }],
            }],
            webhooks: vec![WebhookConfig {
                url: "http://127.0.0.1/hook".into(),
                secret: SecretString::from("secret"),
                max_attempts: 1,
            }],
        }
    }

    #[tokio::test]
    async fn listener_authenticates_acks_and_persists_events() {
        let dir = tempdir().unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = socket.local_addr().unwrap();
        let config = Arc::new(test_config(dir.path().join("db"), address));
        let db = Db::connect(&config.database_path, 1).await.unwrap();
        let storage = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new().filename(&config.database_path),
        )
        .await
        .unwrap();
        sqlx::query("CREATE TRIGGER fail_event_insert BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT, 'test storage failure'); END")
            .execute(&storage)
            .await
            .unwrap();
        let metrics = Arc::new(Metrics::default());
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run_udp_listener(
            socket,
            config,
            db.clone(),
            metrics.clone(),
            cancel.clone(),
        ));
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let message = b"RECEIVE:7;id:c1;password:event-pass;srcnum:001;msg:hello";
        let mut buffer = [0_u8; 128];
        client.send_to(message, address).await.unwrap();
        assert!(
            timeout(Duration::from_millis(100), client.recv_from(&mut buffer))
                .await
                .is_err()
        );
        assert!(db.next_delivery().await.unwrap().is_none());
        sqlx::query("DROP TRIGGER fail_event_insert")
            .execute(&storage)
            .await
            .unwrap();
        client.send_to(message, address).await.unwrap();
        let (size, _) = timeout(Duration::from_secs(1), client.recv_from(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buffer[..size], b"RECEIVE 7 OK\n");
        let delivery = db.next_delivery().await.unwrap().unwrap();
        assert!(delivery.payload.contains("gateway.receive"));
        assert!(!delivery.payload.contains("event-pass"));
        client.send_to(message, address).await.unwrap();
        let (size, _) = timeout(Duration::from_secs(1), client.recv_from(&mut buffer))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buffer[..size], b"RECEIVE 7 OK\n");
        assert!(db.next_delivery().await.unwrap().is_none());
        client
            .send_to(b"STATE:8;id:c1;password:wrong", address)
            .await
            .unwrap();
        assert!(
            timeout(Duration::from_millis(100), client.recv_from(&mut buffer))
                .await
                .is_err()
        );
        assert_eq!(metrics.auth_failures.load(Ordering::Relaxed), 1);
        cancel.cancel();
        task.await.unwrap().unwrap();
    }
}
