use std::{net::SocketAddr, time::Duration};

use secrecy::ExposeSecret;
use serde_json::{Value, json};
use tokio::{
    net::UdpSocket,
    time::{Instant, sleep, timeout_at},
};

use crate::{
    config::{GatewayConfig, LineConfig},
    db::Job,
    error::{Error, Result},
};

pub async fn send(job: &Job, gateway: &GatewayConfig, line: &LineConfig) -> Result<Value> {
    super::validate_udp_text(&job.text)?;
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
    let session = ((job.id.as_u128() as u32) & 0x7fff_ffff).max(1).to_string();
    let message = &job.text;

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
        format!("PASSWORD {session} {}\n", password.expose_secret()).as_bytes(),
        "SEND",
        &session,
        gateway,
        "authentication",
    )
    .await?;
    let submission = format!("SEND {session} 1 {}\n", job.to);
    socket.send(submission.as_bytes()).await?;
    let submission_deadline = Instant::now() + gateway.timeout();
    let reply = async {
        loop {
            let reply = expect_reply(
                &socket,
                &["OK", "WAIT"],
                &session,
                submission_deadline,
                "number",
            )
            .await?;
            let mut fields = reply.split_whitespace();
            let kind = fields.next();
            if fields.nth(1) != Some("1") {
                continue;
            }
            if kind == Some("OK") {
                return Ok(reply);
            }
            sleep(Duration::from_millis(500)).await;
            if Instant::now() >= submission_deadline {
                return Err(Error::Timeout("number"));
            }
            // The gateway's WAIT response authorizes polling with the same telephone ID.
            socket.send(submission.as_bytes()).await?;
        }
    }
    .await;
    let ok = match reply {
        Ok(reply) => reply,
        Err(error @ Error::Gateway(_)) => return Err(error),
        Err(_) => return Err(Error::SendUncertain("UDP submission")),
    };

    let normalized = ok.trim_matches(['\r', '\n']);
    let parts: Vec<_> = normalized.split_whitespace().collect();
    if let Err(error) = send_and_expect(
        &socket,
        format!("DONE {session}\n").as_bytes(),
        "DONE",
        &session,
        gateway,
        "completion",
    )
    .await
    {
        tracing::warn!(job_id=%job.id, error=%error, "gateway accepted SMS but did not confirm session close");
    }
    Ok(
        json!({"session_id":parts[1],"telephone_id":parts[2],"sms_number":parts.get(3),"raw":normalized}),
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
    expect_reply(
        socket,
        &[expected],
        session,
        Instant::now() + gateway.timeout(),
        phase,
    )
    .await
}

async fn expect_reply(
    socket: &UdpSocket,
    expected: &[&str],
    session: &str,
    deadline: Instant,
    phase: &'static str,
) -> Result<String> {
    let mut buffer = [0_u8; 65_535];
    loop {
        let size = timeout_at(deadline, async {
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
            .map_err(|_| Error::Protocol("non-UTF-8 UDP response".into()))?;
        let mut fields = response.split_whitespace();
        let kind = fields.next();
        if fields.next() != Some(session) {
            continue;
        }
        if kind == Some("ERROR") {
            return Err(Error::Gateway(response.trim().to_string()));
        }
        if kind.is_some_and(|kind| expected.contains(&kind)) {
            return Ok(response.to_string());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Job, Transport};
    use chrono::Utc;
    use secrecy::SecretString;
    use uuid::Uuid;
    #[test]
    fn rejects_oversized_utf8_without_truncating() {
        assert!(super::super::validate_udp_text(&"я".repeat(1500)).is_ok());
        assert!(matches!(
            super::super::validate_udp_text(&"я".repeat(1501)),
            Err(Error::Validation(_))
        ));
    }

    #[tokio::test]
    async fn completes_the_goip_udp_state_machine() {
        let response = send_with_mock(true).await.unwrap();
        assert_eq!(response["telephone_id"], "1");
        assert!(response["sms_number"].is_null());
    }

    #[tokio::test]
    async fn missing_submission_reply_is_uncertain() {
        assert!(matches!(
            send_with_mock(false).await,
            Err(Error::SendUncertain("UDP submission"))
        ));
    }

    async fn send_with_mock(confirm_submission: bool) -> Result<Value> {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = server.local_addr().unwrap().port();
        let mock = tokio::spawn(async move {
            let mut buffer = [0_u8; 4096];
            for expected in ["MSG", "PASSWORD", "SEND", "DONE"] {
                let (size, peer) = server.recv_from(&mut buffer).await.unwrap();
                let request = std::str::from_utf8(&buffer[..size]).unwrap();
                assert!(request.starts_with(expected));
                let session = request.split_whitespace().nth(1).unwrap();
                assert!(session.parse::<u32>().is_ok());
                if expected == "SEND" && !confirm_submission {
                    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
                    break;
                }
                let response = match expected {
                    "MSG" => format!("PASSWORD {session}\n"),
                    "PASSWORD" => format!("SEND {session}\n"),
                    "SEND" => {
                        let first = request.to_owned();
                        server
                            .send_to(format!("WAIT {session} 1\n").as_bytes(), peer)
                            .await
                            .unwrap();
                        let (size, repeated_peer) = server.recv_from(&mut buffer).await.unwrap();
                        assert_eq!(repeated_peer, peer);
                        assert_eq!(&buffer[..size], first.as_bytes());
                        let session = first.split_whitespace().nth(1).unwrap();
                        format!("OK {session} 1\n")
                    }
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
            keepalive_ack: Default::default(),
            allowed_sources: vec!["127.0.0.1".parse().unwrap()],
            http_login: None,
            http_password: None,
            timeout_seconds: 1,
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
        let response = send(&job, &gateway, &line).await;
        mock.await.unwrap();
        response
    }
}
