use std::{
    collections::HashSet,
    env, fs,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    time::Duration,
};

use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;

use crate::error::{Error, Result};

fn default_http_bind() -> SocketAddr {
    "0.0.0.0:8080".parse().unwrap()
}
fn default_udp_bind() -> SocketAddr {
    "0.0.0.0:333".parse().unwrap()
}
fn default_db() -> PathBuf {
    PathBuf::from("goipd.sqlite3")
}
fn default_timeout() -> u64 {
    5
}
fn default_poll_attempts() -> u32 {
    10
}
fn default_queue_limit() -> u32 {
    10_000
}
fn default_webhook_attempts() -> u32 {
    12
}
fn default_shutdown() -> u64 {
    30
}
fn default_http_timeout() -> u64 {
    15
}
fn default_http_concurrency() -> usize {
    100
}
fn default_backup_interval() -> u64 {
    86_400
}
fn default_daily_backups() -> usize {
    7
}
fn default_weekly_backups() -> usize {
    4
}
fn default_retention_days() -> u64 {
    90
}
fn default_maintenance_interval() -> u64 {
    3_600
}
fn default_cleanup_batch() -> u32 {
    1_000
}

#[derive(Clone, Debug, Deserialize)]
pub struct Config {
    #[serde(default = "default_http_bind")]
    pub http_bind: SocketAddr,
    #[serde(default = "default_udp_bind")]
    pub udp_bind: SocketAddr,
    #[serde(default)]
    pub management_bind: Option<SocketAddr>,
    #[serde(default = "default_db")]
    pub database_path: PathBuf,
    pub api_token: SecretString,
    #[serde(default = "default_queue_limit")]
    pub queue_limit: u32,
    #[serde(default = "default_shutdown")]
    pub shutdown_grace_seconds: u64,
    #[serde(default = "default_http_timeout")]
    pub http_timeout_seconds: u64,
    #[serde(default = "default_http_concurrency")]
    pub http_concurrency_limit: usize,
    #[serde(default)]
    pub maintenance: MaintenanceConfig,
    #[serde(default)]
    pub gateways: Vec<GatewayConfig>,
    #[serde(default)]
    pub webhooks: Vec<WebhookConfig>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct MaintenanceConfig {
    #[serde(default)]
    pub backup_directory: Option<PathBuf>,
    #[serde(default = "default_backup_interval")]
    pub backup_interval_seconds: u64,
    #[serde(default = "default_daily_backups")]
    pub backup_daily_copies: usize,
    #[serde(default = "default_weekly_backups")]
    pub backup_weekly_copies: usize,
    #[serde(default = "default_retention_days")]
    pub retention_days: u64,
    #[serde(default = "default_maintenance_interval")]
    pub interval_seconds: u64,
    #[serde(default = "default_cleanup_batch")]
    pub cleanup_batch_size: u32,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            backup_directory: None,
            backup_interval_seconds: default_backup_interval(),
            backup_daily_copies: default_daily_backups(),
            backup_weekly_copies: default_weekly_backups(),
            retention_days: default_retention_days(),
            interval_seconds: default_maintenance_interval(),
            cleanup_batch_size: default_cleanup_batch(),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct GatewayConfig {
    pub name: String,
    pub id: String,
    pub host: String,
    #[serde(default)]
    pub http_base_url: Option<String>,
    pub event_password: SecretString,
    pub allowed_sources: Vec<IpAddr>,
    #[serde(default)]
    pub keepalive_ack: KeepaliveAck,
    #[serde(default)]
    pub http_login: Option<String>,
    #[serde(default)]
    pub http_password: Option<SecretString>,
    #[serde(default = "default_timeout")]
    pub timeout_seconds: u64,
    #[serde(default = "default_poll_attempts")]
    pub status_poll_attempts: u32,
    pub lines: Vec<LineConfig>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeepaliveAck {
    #[default]
    Legacy,
    Register,
}

#[derive(Clone, Debug, Deserialize)]
pub struct LineConfig {
    pub number: u16,
    #[serde(default)]
    pub udp_port: Option<u16>,
    #[serde(default)]
    pub udp_password: Option<SecretString>,
    #[serde(default)]
    pub http_enabled: bool,
}

#[derive(Clone, Debug, Deserialize)]
pub struct WebhookConfig {
    pub url: String,
    pub secret: SecretString,
    #[serde(default = "default_webhook_attempts")]
    pub max_attempts: u32,
}

impl Config {
    pub fn load() -> Result<Self> {
        let path = env::var("GOIPD_CONFIG").unwrap_or_else(|_| "goipd.toml".into());
        let raw = fs::read_to_string(&path)
            .map_err(|e| Error::Config(format!("cannot read {path}: {e}")))?;
        let mut config: Self = toml::from_str(&raw).map_err(|e| Error::Config(e.to_string()))?;
        if let Ok(value) = env::var("GOIPD_HTTP_BIND") {
            config.http_bind = value
                .parse()
                .map_err(|e| Error::Config(format!("invalid GOIPD_HTTP_BIND: {e}")))?;
        }
        if let Ok(value) = env::var("GOIPD_UDP_BIND") {
            config.udp_bind = value
                .parse()
                .map_err(|e| Error::Config(format!("invalid GOIPD_UDP_BIND: {e}")))?;
        }
        if let Ok(value) = env::var("GOIPD_MANAGEMENT_BIND") {
            config.management_bind = Some(
                value
                    .parse()
                    .map_err(|e| Error::Config(format!("invalid GOIPD_MANAGEMENT_BIND: {e}")))?,
            );
        }
        if let Ok(value) = env::var("GOIPD_DATABASE_PATH") {
            config.database_path = value.into();
        }
        if let Ok(token) = env::var("GOIPD_API_TOKEN") {
            config.api_token = token.into();
        }
        if let Ok(secret) = env::var("GOIPD_WEBHOOK_SECRET") {
            for webhook in &mut config.webhooks {
                webhook.secret = secret.clone().into();
            }
        }
        resolve_secret(&mut config.api_token)?;
        for gateway in &mut config.gateways {
            resolve_secret(&mut gateway.event_password)?;
            if let Some(secret) = &mut gateway.http_password {
                resolve_secret(secret)?;
            }
            for line in &mut gateway.lines {
                if let Some(secret) = &mut line.udp_password {
                    resolve_secret(secret)?;
                }
            }
        }
        for webhook in &mut config.webhooks {
            resolve_secret(&mut webhook.secret)?;
        }
        config.validate()?;
        Ok(config)
    }

    pub fn validate_production(&self) -> Result<()> {
        if self.api_token.expose_secret().len() < 32 {
            return Err(Error::Config(
                "api_token must contain at least 32 bytes in production".into(),
            ));
        }
        for webhook in &self.webhooks {
            if webhook.secret.expose_secret().len() < 32 {
                return Err(Error::Config(
                    "webhook secrets must contain at least 32 bytes in production".into(),
                ));
            }
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        if self.api_token.expose_secret().is_empty() {
            return Err(Error::Config("api_token must not be empty".into()));
        }
        if self.http_timeout_seconds == 0 || self.http_concurrency_limit == 0 {
            return Err(Error::Config(
                "HTTP timeout and concurrency limit must be positive".into(),
            ));
        }
        if self.maintenance.interval_seconds == 0
            || self.maintenance.backup_interval_seconds == 0
            || self.maintenance.cleanup_batch_size == 0
            || self.maintenance.retention_days == 0
        {
            return Err(Error::Config(
                "maintenance intervals and cleanup batch size must be positive".into(),
            ));
        }
        if self.maintenance.backup_directory.is_some()
            && self.maintenance.backup_daily_copies + self.maintenance.backup_weekly_copies == 0
        {
            return Err(Error::Config(
                "backup retention must keep at least one snapshot".into(),
            ));
        }
        let mut names = HashSet::new();
        let mut ids = HashSet::new();
        for gateway in &self.gateways {
            if !names.insert(&gateway.name) {
                return Err(Error::Config(format!(
                    "duplicate gateway name {}",
                    gateway.name
                )));
            }
            if !ids.insert(&gateway.id) {
                return Err(Error::Config(format!(
                    "duplicate gateway id {}",
                    gateway.id
                )));
            }
            if gateway.allowed_sources.is_empty() {
                return Err(Error::Config(format!(
                    "gateway {} needs allowed_sources",
                    gateway.name
                )));
            }
            if gateway.event_password.expose_secret().is_empty() {
                return Err(Error::Config(format!(
                    "gateway {} has empty event_password",
                    gateway.name
                )));
            }
            if let Some(base_url) = &gateway.http_base_url {
                let url = reqwest::Url::parse(base_url).map_err(|error| {
                    Error::Config(format!(
                        "gateway {} has invalid http_base_url: {error}",
                        gateway.name
                    ))
                })?;
                if !matches!(url.scheme(), "http" | "https")
                    || !url.username().is_empty()
                    || url.password().is_some()
                {
                    return Err(Error::Config(format!(
                        "gateway {} http_base_url must be an HTTP(S) URL without embedded credentials",
                        gateway.name
                    )));
                }
            }
            let mut lines = HashSet::new();
            for line in &gateway.lines {
                if line.number == 0 {
                    return Err(Error::Config(format!(
                        "line number on {} must be positive",
                        gateway.name
                    )));
                }
                if !lines.insert(line.number) {
                    return Err(Error::Config(format!(
                        "duplicate line {} on {}",
                        line.number, gateway.name
                    )));
                }
                if line.udp_port.is_some() != line.udp_password.is_some() {
                    return Err(Error::Config(format!(
                        "line {} on {} needs both udp_port and udp_password",
                        line.number, gateway.name
                    )));
                }
                if line.http_enabled
                    && (gateway.http_login.is_none() || gateway.http_password.is_none())
                {
                    return Err(Error::Config(format!(
                        "line {} on {} enables HTTP without credentials",
                        line.number, gateway.name
                    )));
                }
                if line.udp_port.is_none() && !line.http_enabled {
                    return Err(Error::Config(format!(
                        "line {} on {} enables no transport",
                        line.number, gateway.name
                    )));
                }
            }
        }
        for webhook in &self.webhooks {
            let url = reqwest::Url::parse(&webhook.url)
                .map_err(|e| Error::Config(format!("invalid webhook URL: {e}")))?;
            if !matches!(url.scheme(), "http" | "https") {
                return Err(Error::Config("webhook URL must use http or https".into()));
            }
            if webhook.secret.expose_secret().is_empty() {
                return Err(Error::Config("webhook secret must not be empty".into()));
            }
        }
        Ok(())
    }

    pub fn gateway(&self, name: &str) -> Option<&GatewayConfig> {
        self.gateways.iter().find(|g| g.name == name)
    }
    pub fn incoming_gateway(&self, id: &str, source: IpAddr) -> Option<&GatewayConfig> {
        self.gateways
            .iter()
            .find(|g| g.id == id && g.allowed_sources.contains(&source))
    }
}

fn resolve_secret(secret: &mut SecretString) -> Result<()> {
    if let Some(variable) = secret.expose_secret().strip_prefix("env:") {
        if variable.is_empty() {
            return Err(Error::Config("empty environment variable reference".into()));
        }
        *secret = env::var(variable)
            .map_err(|_| {
                Error::Config(format!(
                    "required secret environment variable {variable} is not set"
                ))
            })?
            .into();
        return Ok(());
    }
    if let Some(path) = secret.expose_secret().strip_prefix("file:") {
        if path.is_empty() {
            return Err(Error::Config("empty secret file reference".into()));
        }
        let mut value = fs::read_to_string(path)
            .map_err(|e| Error::Config(format!("cannot read secret file {path}: {e}")))?;
        if value.ends_with('\n') {
            value.pop();
            if value.ends_with('\r') {
                value.pop();
            }
        }
        if value.is_empty() {
            return Err(Error::Config(format!("secret file {path} is empty")));
        }
        *secret = value.into();
    }
    Ok(())
}

impl GatewayConfig {
    pub fn line(&self, number: u16) -> Option<&LineConfig> {
        self.lines.iter().find(|l| l.number == number)
    }
    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_seconds)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn rejects_duplicate_gateways() {
        let gateway = GatewayConfig {
            name: "one".into(),
            id: "g1".into(),
            host: "127.0.0.1".into(),
            http_base_url: None,
            event_password: "p".into(),
            keepalive_ack: Default::default(),
            allowed_sources: vec!["127.0.0.1".parse().unwrap()],
            http_login: None,
            http_password: None,
            timeout_seconds: 1,
            status_poll_attempts: 1,
            lines: vec![LineConfig {
                number: 1,
                udp_port: Some(9991),
                udp_password: Some("p".into()),
                http_enabled: false,
            }],
        };
        let config = Config {
            http_bind: default_http_bind(),
            udp_bind: default_udp_bind(),
            management_bind: None,
            database_path: default_db(),
            api_token: "token".into(),
            queue_limit: 1,
            shutdown_grace_seconds: 1,
            http_timeout_seconds: default_http_timeout(),
            http_concurrency_limit: default_http_concurrency(),
            maintenance: MaintenanceConfig::default(),
            gateways: vec![gateway.clone(), gateway],
            webhooks: vec![],
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn resolves_file_secrets_and_requires_production_strength() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("secret");
        fs::write(&path, format!("{}\n", "x".repeat(32))).unwrap();
        let mut secret = SecretString::from(format!("file:{}", path.display()));
        resolve_secret(&mut secret).unwrap();
        assert_eq!(secret.expose_secret(), "x".repeat(32));
    }
}
