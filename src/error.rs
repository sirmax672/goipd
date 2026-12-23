use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("configuration error: {0}")]
    Config(String),
    #[error("invalid GOIP packet: {0}")]
    Protocol(String),
    #[error("gateway authentication failed")]
    GatewayAuth,
    #[error("gateway error: {0}")]
    Gateway(String),
    #[error("gateway timeout during {0}")]
    Timeout(&'static str),
    #[error("SMS may have been accepted by the gateway during {0}")]
    SendUncertain(&'static str),
    #[error("transport error: {0}")]
    Io(#[from] std::io::Error),
    #[error("HTTP transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("database migration error: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("not found")]
    NotFound,
    #[error("unauthorized")]
    Unauthorized,
    #[error("conflicting idempotency key")]
    Conflict,
    #[error("queue limit reached")]
    QueueFull,
    #[error("service temporarily unavailable: {0}")]
    Unavailable(&'static str),
    #[error("invalid request: {0}")]
    Validation(String),
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Serialize)]
struct ApiError {
    code: &'static str,
    message: String,
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let (status, code, public) = match &self {
            Self::Unauthorized => (StatusCode::UNAUTHORIZED, "unauthorized", self.to_string()),
            Self::NotFound => (StatusCode::NOT_FOUND, "not_found", self.to_string()),
            Self::Conflict => (
                StatusCode::CONFLICT,
                "idempotency_conflict",
                self.to_string(),
            ),
            Self::QueueFull => (
                StatusCode::TOO_MANY_REQUESTS,
                "queue_full",
                self.to_string(),
            ),
            Self::Validation(_) | Self::Protocol(_) => {
                (StatusCode::BAD_REQUEST, "invalid_request", self.to_string())
            }
            Self::Database(_) | Self::Migration(_) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "service temporarily unavailable".into(),
            ),
            Self::Unavailable(_) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                self.to_string(),
            ),
            _ => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                "internal service error".into(),
            ),
        };
        (
            status,
            Json(ApiError {
                code,
                message: public,
            }),
        )
            .into_response()
    }
}
