use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    extract::{Query, State},
    response::Html,
    routing::get,
};
use secrecy::SecretString;
use tokio::net::{TcpListener, UdpSocket};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

use crate::{
    config::{Config, GatewayConfig, LineConfig},
    error::Result,
};

pub const GATEWAY_NAME: &str = "simulator";
const GATEWAY_ID: &str = "simulator";
const EVENT_PASSWORD: &str = "simulation-event";
const SEND_PASSWORD: &str = "simulation-send";
const HTTP_LOGIN: &str = "simulation";
const UDP_PORT: u16 = 19_991;
const HTTP_PORT: u16 = 18_081;

pub fn configure(config: &mut Config) -> Result<()> {
    config
        .gateways
        .retain(|gateway| gateway.name != GATEWAY_NAME && gateway.id != GATEWAY_ID);
    config.gateways.push(GatewayConfig {
        name: GATEWAY_NAME.into(),
        id: GATEWAY_ID.into(),
        host: Ipv4Addr::LOCALHOST.to_string(),
        http_base_url: Some(format!("http://{}:{HTTP_PORT}", Ipv4Addr::LOCALHOST)),
        event_password: SecretString::from(EVENT_PASSWORD),
        keepalive_ack: Default::default(),
        allowed_sources: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
        http_login: Some(HTTP_LOGIN.into()),
        http_password: Some(SecretString::from(SEND_PASSWORD)),
        timeout_seconds: 2,
        status_poll_attempts: 3,
        lines: vec![LineConfig {
            number: 1,
            udp_port: Some(UDP_PORT),
            udp_password: Some(SecretString::from(SEND_PASSWORD)),
            http_enabled: true,
        }],
    });
    config.validate()
}

pub struct Simulator {
    udp: UdpSocket,
    http: TcpListener,
}

impl Simulator {
    pub async fn bind() -> Result<Self> {
        Ok(Self {
            udp: UdpSocket::bind((Ipv4Addr::LOCALHOST, UDP_PORT)).await?,
            http: TcpListener::bind((Ipv4Addr::LOCALHOST, HTTP_PORT)).await?,
        })
    }

    pub async fn run(
        self,
        event_target: SocketAddr,
        cancel: CancellationToken,
    ) -> std::io::Result<()> {
        info!(
            gateway = GATEWAY_NAME,
            udp_port = UDP_PORT,
            http_port = HTTP_PORT,
            "GOIP simulation services ready"
        );
        let state = SimulationState::default();
        let router = Router::new()
            .route("/default/en_US/send.html", get(send_sms))
            .route("/default/en_US/send_status.xml", get(send_status))
            .with_state(state);
        let http_cancel = cancel.clone();
        let http =
            axum::serve(self.http, router).with_graceful_shutdown(http_cancel.cancelled_owned());
        let udp = run_udp(self.udp, event_target, cancel);
        tokio::try_join!(http, udp)?;
        Ok(())
    }
}

#[derive(Clone, Default)]
struct SimulationState {
    last_send_id: Arc<AtomicU64>,
}

async fn send_sms(
    State(state): State<SimulationState>,
    Query(query): Query<HashMap<String, String>>,
) -> Html<String> {
    let id = state.last_send_id.fetch_add(1, Ordering::Relaxed) + 1;
    let line = query.get("l").map(String::as_str).unwrap_or("1");
    let number = query.get("n").map(String::as_str).unwrap_or("unknown");
    Html(format!("Sending,L{line} Send SMS to:{number}; ID:{id:08x}"))
}

async fn send_status(State(state): State<SimulationState>) -> Html<String> {
    let id = state.last_send_id.load(Ordering::Relaxed);
    Html(format!(
        "<send-sms-status><id1>{id:08x}</id1><status1>DONE</status1><error1/></send-sms-status>"
    ))
}

async fn run_udp(
    socket: UdpSocket,
    event_target: SocketAddr,
    cancel: CancellationToken,
) -> std::io::Result<()> {
    let mut events = tokio::time::interval(Duration::from_secs(3));
    let mut sequence = 0_u64;
    let mut buffer = [0_u8; 65_535];
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            _ = events.tick() => {
                sequence += 1;
                let packet = simulated_event(sequence);
                socket.send_to(packet.as_bytes(), event_target).await?;
                debug!(sequence, "sent simulated GOIP event");
            }
            ready = socket.readable() => {
                ready?;
                match socket.try_recv_from(&mut buffer) {
                    Ok((size, peer)) => respond_to_udp(&socket, &buffer[..size], peer).await?,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(error) => return Err(error),
                }
            }
        }
    }
}

async fn respond_to_udp(socket: &UdpSocket, bytes: &[u8], peer: SocketAddr) -> std::io::Result<()> {
    let Ok(request) = std::str::from_utf8(bytes) else {
        return Ok(());
    };
    let mut parts = request.split_whitespace();
    let Some(command) = parts.next() else {
        return Ok(());
    };
    let Some(session) = parts.next() else {
        return Ok(());
    };
    let response = match command {
        "MSG" => Some(format!("PASSWORD {session}\n")),
        "PASSWORD" => Some(format!("SEND {session}\n")),
        "SEND" => Some(format!("OK {session} 1 0\n")),
        "DONE" => Some(format!("DONE {session}")),
        _ => None,
    };
    if let Some(response) = response {
        socket.send_to(response.as_bytes(), peer).await?;
    }
    Ok(())
}

fn simulated_event(sequence: u64) -> String {
    match sequence % 3 {
        1 => format!(
            "req:{sequence};id:{GATEWAY_ID};pass:{EVENT_PASSWORD};num:001;signal:24;gsm_status:LOGIN;voip_status:LOGIN;voip_state:IDLE;remain_time:-1;imei:000000000000001;pro:SIM;idle:1;disable_status:0;SMS_LOGIN:Y;CGATT:Y;"
        ),
        2 => format!(
            "RECEIVE:{sequence};id:{GATEWAY_ID};password:{EVENT_PASSWORD};srcnum:001;msg:Simulated inbound SMS {sequence}"
        ),
        _ => format!(
            "STATE:{sequence};id:{GATEWAY_ID};password:{EVENT_PASSWORD};gsm_remain_state:IDLE"
        ),
    }
}

pub fn event_target(bind: SocketAddr) -> SocketAddr {
    let ip = if bind.ip().is_unspecified() {
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else {
        bind.ip()
    };
    SocketAddr::new(ip, bind.port())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use chrono::Utc;
    use uuid::Uuid;

    use crate::{
        config::{Config, MaintenanceConfig},
        db::{Job, Transport},
        transport,
    };

    use super::*;

    #[tokio::test]
    async fn simulator_supports_udp_and_http_jobs() {
        let mut config = Config {
            http_bind: "127.0.0.1:0".parse().unwrap(),
            udp_bind: "127.0.0.1:0".parse().unwrap(),
            management_bind: None,
            database_path: PathBuf::from("unused"),
            api_token: SecretString::from("token"),
            queue_limit: 10,
            shutdown_grace_seconds: 1,
            http_timeout_seconds: 15,
            http_concurrency_limit: 10,
            maintenance: MaintenanceConfig::default(),
            gateways: vec![],
            webhooks: vec![],
        };
        configure(&mut config).unwrap();
        let inbound = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let simulator = Simulator::bind().await.unwrap();
        let cancel = CancellationToken::new();
        let target = inbound.local_addr().unwrap();
        let simulation_cancel = cancel.clone();
        let task = tokio::spawn(async move { simulator.run(target, simulation_cancel).await });
        let gateway = config.gateway(GATEWAY_NAME).unwrap();
        for mode in [Transport::Udp, Transport::Http] {
            let now = Utc::now();
            let job = Job {
                id: Uuid::new_v4(),
                status: "sending".into(),
                gateway: GATEWAY_NAME.into(),
                line: 1,
                transport: mode,
                to: "001".into(),
                text: "simulation test".into(),
                response: None,
                error: None,
                created_at: now,
                updated_at: now,
            };
            assert!(transport::send(&job, gateway).await.is_ok());
        }
        cancel.cancel();
        task.await.unwrap().unwrap();
    }
}
