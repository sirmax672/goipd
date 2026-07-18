use std::{net::SocketAddr, time::Instant};

use secrecy::ExposeSecret;
use serde_json::{Value, json};
use tokio::{net::UdpSocket, time::timeout_at};

use crate::{
    config::{GatewayConfig, LineConfig},
    db::Job,
    error::{Error, Result},
};

pub async fn send(job: &Job, gateway: &GatewayConfig, line: &LineConfig) -> Result<Value> {
    let port = line
        .udp_port
        .ok_or_else(|| Error::Validation(format!("UDP is disabled for line {}", line.number)))?;
    let password = line
        .udp_password
        .as_ref()
        .ok_or_else(|| Error::Validation("missing UDP password".into()))?;
    let address = resolve(&gateway.host, port).await?;
    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    socket.connect(address).await?;
    let session = job.id.simple().to_string();
    let message = truncate_utf8(&job.text, 3000);

    send_and_expect(
        &socket,
        format!("MSG {session} {} {message}\n", message.len()).as_bytes(),
        "PASSWORD",
        &session,
        gateway,
        "message",
    )
    .await?;
    send_and_expect(
        &socket,
        format!("PASSWORD {session} {}", password.expose_secret()).as_bytes(),
        "SEND",
        &session,
        gateway,
        "authentication",
    )
    .await?;
    let ok = send_and_expect(
        &socket,
        format!("SEND {session} 1 {}", job.to).as_bytes(),
        "OK",
        &session,
        gateway,
        "number",
    )
    .await?;
    send_and_expect(
        &socket,
        format!("DONE {session}").as_bytes(),
        "DONE",
        &session,
        gateway,
        "completion",
    )
    .await?;

    let normalized = ok.trim_matches(['\r', '\n']);
    let parts: Vec<_> = normalized.split_whitespace().collect();
    if parts.len() < 4 {
        return Err(Error::Gateway(format!(
            "malformed OK response: {normalized}"
        )));
    }
    Ok(
        json!({"session_id":parts[1],"telephone_id":parts[2],"sms_number":parts[3],"raw":normalized}),
    )
}

async fn resolve(host: &str, port: u16) -> Result<SocketAddr> {
    tokio::net::lookup_host((host, port))
        .await?
        .next()
        .ok_or_else(|| Error::Gateway(format!("cannot resolve {host}")))
}

async fn send_and_expect(
    socket: &UdpSocket,
    request: &[u8],
    expected: &str,
    session: &str,
    gateway: &GatewayConfig,
    phase: &'static str,
) -> Result<String> {
    socket.send(request).await?;
    let deadline = Instant::now() + gateway.timeout();
    let expected_prefix = format!("{expected} {session}");
    let error_prefix = format!("ERROR {session}");
    let mut buffer = [0_u8; 65_535];
    loop {
        let size = timeout_at(deadline.into(), async {
            loop {
                socket.readable().await?;
                match socket.try_recv(&mut buffer) {
                    Ok(size) => return Ok(size),
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(error) => return Err(error),
                }
            }
        })
        .await
        .map_err(|_| Error::Timeout(phase))??;
        let response = std::str::from_utf8(&buffer[..size])
            .map_err(|_| Error::Gateway("non-UTF-8 UDP response".into()))?;
        if response.starts_with(&error_prefix) {
            return Err(Error::Gateway(response.trim().to_string()));
        }
        if response.starts_with(&expected_prefix) {
            return Ok(response.to_string());
        }
    }
}

fn truncate_utf8(value: &str, max_bytes: usize) -> &str {
    if value.len() <= max_bytes {
        return value;
    }
    let mut end = max_bytes;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Job, Transport};
    use chrono::Utc;
    use secrecy::SecretString;
    use uuid::Uuid;
    #[test]
    fn truncates_at_utf8_boundary() {
        let text = format!("{}é", "a".repeat(2999));
        let cut = truncate_utf8(&text, 3000);
        assert_eq!(cut.len(), 2999);
    }

    #[tokio::test]
    async fn completes_the_goip_udp_state_machine() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = server.local_addr().unwrap().port();
        let mock = tokio::spawn(async move {
            let mut buffer = [0_u8; 4096];
            for expected in ["MSG", "PASSWORD", "SEND", "DONE"] {
                let (size, peer) = server.recv_from(&mut buffer).await.unwrap();
                let request = std::str::from_utf8(&buffer[..size]).unwrap();
                assert!(request.starts_with(expected));
                let session = request.split_whitespace().nth(1).unwrap();
                let response = match expected {
                    "MSG" => format!("PASSWORD {session}\n"),
                    "PASSWORD" => format!("SEND {session}\n"),
                    "SEND" => format!("OK {session} 1 0\n"),
                    _ => format!("DONE {session}"),
                };
                server.send_to(response.as_bytes(), peer).await.unwrap();
            }
        });
        let gateway = GatewayConfig {
            name: "g".into(),
            id: "id".into(),
            host: "127.0.0.1".into(),
            http_base_url: None,
            event_password: SecretString::from("event"),
            allowed_sources: vec!["127.0.0.1".parse().unwrap()],
            http_login: None,
            http_password: None,
            timeout_seconds: 2,
            status_poll_attempts: 1,
            lines: vec![],
        };
        let line = LineConfig {
            number: 1,
            udp_port: Some(port),
            udp_password: Some(SecretString::from("password")),
            http_enabled: false,
        };
        let now = Utc::now();
        let job = Job {
            id: Uuid::new_v4(),
            status: "sending".into(),
            gateway: "g".into(),
            line: 1,
            transport: Transport::Udp,
            to: "001".into(),
            text: "hello".into(),
            response: None,
            error: None,
            created_at: now,
            updated_at: now,
        };
        let response = send(&job, &gateway, &line).await.unwrap();
        assert_eq!(response["sms_number"], "0");
        mock.await.unwrap();
    }
}
