mod http;
mod udp;

use serde_json::Value;

use crate::{
    config::GatewayConfig,
    db::{Job, Transport},
    error::{Error, Result},
};

pub async fn send(job: &Job, gateway: &GatewayConfig) -> Result<Value> {
    let line = gateway.line(job.line).ok_or_else(|| {
        Error::Validation(format!("gateway {} has no line {}", gateway.name, job.line))
    })?;
    match job.transport {
        Transport::Udp => udp::send(job, gateway, line).await,
        Transport::Http => http::send(job, gateway, line).await,
    }
}
