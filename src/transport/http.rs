use std::collections::HashMap;

use quick_xml::{Reader, events::Event};
use reqwest::{Client, redirect::Policy};
use secrecy::ExposeSecret;
use serde_json::{Value, json};
use tokio::time::sleep;

use crate::{
    config::{GatewayConfig, LineConfig},
    db::Job,
    error::{Error, Result},
};

pub async fn send(job: &Job, gateway: &GatewayConfig, line: &LineConfig) -> Result<Value> {
    if !line.http_enabled {
        return Err(Error::Validation(format!(
            "HTTP is disabled for line {}",
            line.number
        )));
    }
    let login = gateway
        .http_login
        .as_ref()
        .ok_or_else(|| Error::Validation("missing HTTP login".into()))?;
    let password = gateway
        .http_password
        .as_ref()
        .ok_or_else(|| Error::Validation("missing HTTP password".into()))?;
    let client = Client::builder()
        .timeout(gateway.timeout())
        .redirect(Policy::none())
        .build()?;
    let configured_base = gateway.http_base_url.as_deref().unwrap_or(&gateway.host);
    let base = if configured_base.starts_with("http://") || configured_base.starts_with("https://")
    {
        configured_base.trim_end_matches('/').to_string()
    } else {
        format!("http://{}", configured_base.trim_end_matches('/'))
    };
    let send_url = format!("{base}/default/en_US/send.html");
    let response = client
        .get(send_url)
        .query(&[
            ("u", login.as_str()),
            ("p", password.expose_secret()),
            ("l", &line.number.to_string()),
            ("n", &job.to),
            ("m", &job.text),
        ])
        .send()
        .await
        .map_err(|error| {
            if error.is_builder() || error.is_connect() {
                Error::Gateway(format!(
                    "GOIP HTTP connection failed: {}",
                    error.without_url()
                ))
            } else {
                Error::SendUncertain("HTTP submission")
            }
        })?;
    if response.status() != reqwest::StatusCode::OK {
        if !matches!(response.status().as_u16(), 400 | 401 | 403 | 404 | 405) {
            return Err(Error::SendUncertain("HTTP submission reply"));
        }
        return Err(Error::Gateway(format!(
            "GOIP HTTP send returned {}",
            response.status()
        )));
    }
    let raw = response
        .text()
        .await
        .map_err(|_| Error::SendUncertain("HTTP submission reply"))?
        .trim()
        .to_string();
    let id = parse_send_response(&raw)?;

    let status_url = format!("{base}/default/en_US/send_status.xml");
    for attempt in 0..=gateway.status_poll_attempts {
        let response = client
            .get(&status_url)
            .query(&[("u", login.as_str()), ("p", password.expose_secret())])
            .send()
            .await
            .map_err(|_| Error::SendUncertain("HTTP status polling"))?;
        if response.status() == reqwest::StatusCode::OK {
            let xml = response
                .text()
                .await
                .map_err(|_| Error::SendUncertain("HTTP status polling"))?;
            if let Ok(status) = parse_status(&xml, line.number)
                && status.id == id
                && status.status.eq_ignore_ascii_case("done")
            {
                if status.error.trim().is_empty() {
                    return Ok(json!({"id":id,"raw":raw,"status":"sent"}));
                }
                return Err(Error::Gateway(status.error));
            }
        }
        if attempt < gateway.status_poll_attempts {
            sleep(std::time::Duration::from_secs(1)).await;
        }
    }
    Err(Error::SendUncertain("HTTP status polling"))
}

fn parse_send_response(response: &str) -> Result<String> {
    let lower = response.to_ascii_lowercase();
    if lower.starts_with("error") {
        return Err(Error::Gateway("GOIP rejected the HTTP submission".into()));
    }
    if !lower.starts_with("sending") {
        return Err(Error::SendUncertain("HTTP submission reply"));
    }
    response
        .split_whitespace()
        .last()
        .and_then(|v| v.split_once(':'))
        .filter(|(key, _)| key.eq_ignore_ascii_case("id"))
        .map(|(_, id)| id.to_string())
        .ok_or(Error::SendUncertain("HTTP submission reply"))
}

struct Status {
    id: String,
    status: String,
    error: String,
}

fn parse_status(xml: &str, line: u16) -> Result<Status> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);
    let wanted = [
        format!("id{line}"),
        format!("status{line}"),
        format!("error{line}"),
    ];
    let mut current = None;
    let mut values = HashMap::new();
    loop {
        match reader.read_event() {
            Ok(Event::Start(tag)) => {
                let name = String::from_utf8_lossy(tag.name().as_ref()).into_owned();
                if wanted.contains(&name) {
                    current = Some(name);
                }
            }
            Ok(Event::Empty(tag)) => {
                let name = String::from_utf8_lossy(tag.name().as_ref()).into_owned();
                if wanted.contains(&name) {
                    values.insert(name, String::new());
                }
            }
            Ok(Event::Text(text)) => {
                if let Some(name) = current.take() {
                    values.insert(
                        name,
                        text.decode()
                            .map_err(|e| Error::Gateway(format!("invalid status XML: {e}")))?
                            .into_owned(),
                    );
                }
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(Error::Gateway(format!("invalid status XML: {e}"))),
            _ => {}
        }
    }
    Ok(Status {
        id: values.remove(&wanted[0]).unwrap_or_default(),
        status: values.remove(&wanted[1]).unwrap_or_default(),
        error: values.remove(&wanted[2]).unwrap_or_default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Job, Transport};
    use chrono::Utc;
    use secrecy::SecretString;
    use tokio::{io::AsyncWriteExt, net::TcpListener};
    use uuid::Uuid;
    #[test]
    fn parses_http_responses() {
        assert_eq!(
            parse_send_response("Sending,L1 Send SMS to:001; ID:00000e7c").unwrap(),
            "00000e7c"
        );
        let status = parse_status("<send-sms-status><id1>00000e7c</id1><status1>DONE</status1><error1/></send-sms-status>",1).unwrap();
        assert_eq!(status.id, "00000e7c");
        assert_eq!(status.status, "DONE");
        assert!(status.error.is_empty());
    }

    #[tokio::test]
    async fn completes_the_goip_http_workflow() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mock = tokio::spawn(async move {
            for body in [
                "Sending,L1 Send SMS to:001; ID:abc",
                "<send-sms-status><id1>abc</id1><status1>DONE</status1><error1/></send-sms-status>",
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0_u8; 2048];
                let size = loop {
                    stream.readable().await.unwrap();
                    match stream.try_read(&mut request) {
                        Ok(size) => break size,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                        Err(error) => panic!("mock HTTP request read failed: {error}"),
                    }
                };
                assert!(
                    std::str::from_utf8(&request[..size])
                        .unwrap()
                        .starts_with("GET /default/en_US/")
                );
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let gateway = GatewayConfig {
            name: "g".into(),
            id: "id".into(),
            host: format!("http://{address}"),
            http_base_url: None,
            event_password: SecretString::from("event"),
            keepalive_ack: Default::default(),
            allowed_sources: vec!["127.0.0.1".parse().unwrap()],
            http_login: Some("admin".into()),
            http_password: Some(SecretString::from("password")),
            timeout_seconds: 2,
            status_poll_attempts: 1,
            lines: vec![],
        };
        let line = LineConfig {
            number: 1,
            udp_port: None,
            udp_password: None,
            http_enabled: true,
        };
        let now = Utc::now();
        let job = Job {
            id: Uuid::new_v4(),
            status: "sending".into(),
            gateway: "g".into(),
            line: 1,
            transport: Transport::Http,
            to: "001".into(),
            text: "hello".into(),
            response: None,
            error: None,
            created_at: now,
            updated_at: now,
        };
        let response = send(&job, &gateway, &line).await.unwrap();
        assert_eq!(response["id"], "abc");
        mock.await.unwrap();
    }
}
