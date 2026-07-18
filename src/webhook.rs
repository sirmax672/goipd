use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use chrono::Utc;
use hmac::{Hmac, KeyInit, Mac};
use reqwest::Client;
use secrecy::ExposeSecret;
use sha2::Sha256;
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};

use crate::{config::Config, db::Db, metrics::Metrics};

pub async fn run(config: Arc<Config>, db: Db, metrics: Arc<Metrics>, cancel: CancellationToken) {
    let client = match Client::builder().timeout(Duration::from_secs(10)).build() {
        Ok(v) => v,
        Err(e) => {
            error!(error=%e,"cannot build webhook client");
            return;
        }
    };
    loop {
        if cancel.is_cancelled() {
            return;
        }
        match db.next_delivery().await {
            Ok(Some(delivery)) => {
                let Some(target) = config.webhooks.get(delivery.webhook_index) else {
                    error!(
                        index = delivery.webhook_index,
                        "webhook configuration no longer exists"
                    );
                    return;
                };
                metrics.webhook_attempts.fetch_add(1, Ordering::Relaxed);
                let timestamp = Utc::now().timestamp().to_string();
                let signature = sign(
                    target.secret.expose_secret().as_bytes(),
                    &timestamp,
                    delivery.payload.as_bytes(),
                );
                let result = client
                    .post(&target.url)
                    .header("content-type", "application/json")
                    .header("user-agent", concat!("goipd/", env!("CARGO_PKG_VERSION")))
                    .header("x-goipd-event-id", delivery.event_id.to_string())
                    .header("x-goipd-timestamp", &timestamp)
                    .header("x-goipd-signature", format!("sha256={signature}"))
                    .header(
                        "x-goipd-delivery-attempt",
                        (delivery.attempts + 1).to_string(),
                    )
                    .body(delivery.payload.clone())
                    .send()
                    .await;
                match result {
                    Ok(response) if response.status().is_success() => {
                        if let Err(e) = db.delivery_succeeded(&delivery).await {
                            error!(error=%e,"cannot persist webhook success");
                        }
                    }
                    other => {
                        metrics.webhook_failures.fetch_add(1, Ordering::Relaxed);
                        let message = match other {
                            Ok(r) => format!("webhook returned {}", r.status()),
                            Err(e) => e.to_string(),
                        };
                        warn!(event_id=%delivery.event_id,error=%message,"webhook delivery failed");
                        if let Err(e) = db
                            .delivery_failed(&delivery, target.max_attempts, &message)
                            .await
                        {
                            error!(error=%e,"cannot persist webhook failure");
                        }
                    }
                }
            }
            Ok(None) => {
                tokio::select! { _ = cancel.cancelled() => return, _ = tokio::time::sleep(Duration::from_millis(250)) => {} }
            }
            Err(e) => {
                error!(error=%e,"cannot load webhook delivery");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

fn sign(secret: &[u8], timestamp: &str, body: &[u8]) -> String {
    let mut mac =
        <Hmac<Sha256> as KeyInit>::new_from_slice(secret).expect("HMAC accepts any key size");
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn signature_is_stable() {
        assert_eq!(sign(b"secret", "1", b"{}"), sign(b"secret", "1", b"{}"));
        assert_ne!(sign(b"secret", "1", b"{}"), sign(b"other", "1", b"{}"));
    }
}
