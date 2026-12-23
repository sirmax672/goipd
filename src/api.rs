use std::{sync::Arc, sync::atomic::Ordering, time::Duration};

use axum::{
    Json, Router,
    body::Body,
    extract::{MatchedPath, Path, Query, Request, State},
    http::{HeaderMap, HeaderName, StatusCode},
    middleware::{Next, from_fn_with_state},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use secrecy::ExposeSecret;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tower_http::{
    catch_panic::CatchPanicLayer,
    limit::RequestBodyLimitLayer,
    request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer},
    trace::TraceLayer,
};
use tracing::info_span;
use uuid::Uuid;

use crate::{
    config::Config,
    db::{Db, IncomingSms, Job, NewJob, Transport},
    error::{Error, Result},
    metrics::Metrics,
};

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub db: Db,
    pub metrics: Arc<Metrics>,
}

pub fn router(state: AppState) -> Router {
    api_router(state.clone()).merge(management_router(state))
}

pub fn api_router(state: AppState) -> Router {
    let request_id = HeaderName::from_static("x-request-id");
    let concurrency = Arc::new(tokio::sync::Semaphore::new(
        state.config.http_concurrency_limit,
    ));
    Router::new()
        .route("/v1/messages", post(create_message))
        .route("/v1/messages/{id}", get(get_message))
        .route("/v1/inbox", get(get_inbox))
        .route_layer(from_fn_with_state(
            state.metrics.clone(),
            record_request_metrics,
        ))
        .route_layer(from_fn_with_state(
            Duration::from_secs(state.config.http_timeout_seconds),
            enforce_timeout,
        ))
        .route_layer(from_fn_with_state(concurrency, enforce_concurrency))
        .layer(RequestBodyLimitLayer::new(64 * 1024))
        .layer(
            TraceLayer::new_for_http().make_span_with(|request: &axum::http::Request<Body>| {
                let request_id = request
                    .headers()
                    .get("x-request-id")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or("unknown");
                info_span!(
                    "http_request",
                    method = %request.method(),
                    uri = %request.uri(),
                    request_id
                )
            }),
        )
        .layer(PropagateRequestIdLayer::new(request_id.clone()))
        .layer(SetRequestIdLayer::new(request_id, MakeRequestUuid))
        .layer(CatchPanicLayer::new())
        .with_state(state)
}

async fn enforce_concurrency(
    State(slots): State<Arc<tokio::sync::Semaphore>>,
    request: Request,
    next: Next,
) -> Response {
    let Ok(_permit) = slots.try_acquire_owned() else {
        return Error::Unavailable("request concurrency limit reached").into_response();
    };
    next.run(request).await
}

async fn enforce_timeout(
    State(timeout): State<Duration>,
    request: Request,
    next: Next,
) -> Response {
    match tokio::time::timeout(timeout, next.run(request)).await {
        Ok(response) => response,
        Err(_) => Error::Unavailable("request timed out").into_response(),
    }
}

async fn record_request_metrics(
    State(metrics): State<Arc<Metrics>>,
    request: Request,
    next: Next,
) -> Response {
    let method = request.method().as_str().to_string();
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or("unknown", MatchedPath::as_str)
        .to_string();
    let started = std::time::Instant::now();
    let response = next.run(request).await;
    metrics.record_request(
        &method,
        &route,
        response.status().as_u16(),
        started.elapsed().as_micros() as u64,
    );
    response
}

pub fn management_router(state: AppState) -> Router {
    Router::new()
        .route("/health/live", get(|| async { StatusCode::NO_CONTENT }))
        .route("/health/ready", get(readiness))
        .route("/metrics", get(metrics))
        .with_state(state)
}

async fn create_message(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<NewJob>,
) -> Result<impl IntoResponse> {
    authenticate(&headers, &state.config)?;
    validate_job(&input, &state.config)?;
    let idempotency = headers
        .get("idempotency-key")
        .map(|v| {
            v.to_str()
                .map_err(|_| Error::Validation("Idempotency-Key is not valid ASCII".into()))
        })
        .transpose()?;
    if idempotency.is_some_and(|v| v.is_empty() || v.len() > 255) {
        return Err(Error::Validation(
            "Idempotency-Key must contain 1-255 characters".into(),
        ));
    }
    let job = state
        .db
        .enqueue(&input, idempotency, state.config.queue_limit)
        .await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(JobAccepted {
            id: job.id,
            status: job.status,
        }),
    ))
}

async fn get_message(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> Result<Json<Job>> {
    authenticate(&headers, &state.config)?;
    Ok(Json(state.db.get_job(id).await?))
}

#[derive(Deserialize)]
struct InboxQuery {
    #[serde(default)]
    after: i64,
    limit: Option<i64>,
}

#[derive(Serialize)]
struct InboxPage {
    messages: Vec<IncomingSms>,
    next_cursor: i64,
}

async fn get_inbox(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<InboxQuery>,
) -> Result<impl IntoResponse> {
    authenticate(&headers, &state.config)?;
    let limit = query.limit.unwrap_or(50);
    if query.after < 0 || !(1..=100).contains(&limit) {
        return Err(Error::Validation(
            "after must be nonnegative and limit must be between 1 and 100".into(),
        ));
    }
    let messages = state.db.incoming_sms(query.after, limit).await?;
    let next_cursor = messages.last().map_or(query.after, |sms| sms.cursor);
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(InboxPage {
            messages,
            next_cursor,
        }),
    ))
}

async fn readiness(State(state): State<AppState>) -> Response {
    if !state.metrics.critical_tasks_healthy.load(Ordering::Relaxed) {
        return (StatusCode::SERVICE_UNAVAILABLE, "critical task unavailable").into_response();
    }
    match state.db.ping().await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(_) => (StatusCode::SERVICE_UNAVAILABLE, "database unavailable").into_response(),
    }
}

async fn metrics(State(state): State<AppState>) -> Response {
    let values = tokio::try_join!(
        state.db.queue_depth(),
        state.db.oldest_queued_seconds(),
        state.db.pending_webhooks(),
        state.db.failed_webhooks(),
        state.db.database_bytes(),
    );
    match values {
        Ok((depth, oldest, pending, failed, bytes)) => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/plain; version=0.0.4")
            .body(Body::from(
                state.metrics.render(depth, oldest, pending, failed, bytes),
            ))
            .unwrap(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

fn authenticate(headers: &HeaderMap, config: &Config) -> Result<()> {
    let token = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(Error::Unauthorized)?;
    if !bool::from(
        token
            .as_bytes()
            .ct_eq(config.api_token.expose_secret().as_bytes()),
    ) {
        return Err(Error::Unauthorized);
    }
    Ok(())
}

fn validate_job(job: &NewJob, config: &Config) -> Result<()> {
    if job.line == 0 {
        return Err(Error::Validation("line must be positive".into()));
    }
    if job.to.is_empty() || job.to.len() > 64 || job.to.chars().any(char::is_control) {
        return Err(Error::Validation(
            "to must contain 1-64 non-control characters".into(),
        ));
    }
    if job.text.is_empty() {
        return Err(Error::Validation("text must not be empty".into()));
    }
    if job.transport == Transport::Udp {
        crate::transport::validate_udp_text(&job.text)?;
    }
    let gateway = config
        .gateway(&job.gateway)
        .ok_or_else(|| Error::Validation(format!("unknown gateway {}", job.gateway)))?;
    let line = gateway
        .line(job.line)
        .ok_or_else(|| Error::Validation(format!("unknown line {}", job.line)))?;
    match job.transport {
        Transport::Udp if line.udp_port.is_none() => {
            Err(Error::Validation("UDP is disabled for this route".into()))
        }
        Transport::Http if !line.http_enabled => {
            Err(Error::Validation("HTTP is disabled for this route".into()))
        }
        _ => Ok(()),
    }
}

#[derive(Serialize)]
struct JobAccepted {
    id: Uuid,
    status: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{GatewayConfig, LineConfig, MaintenanceConfig};
    use axum::{body::to_bytes, http::Request};
    use secrecy::SecretString;
    use std::{net::IpAddr, path::PathBuf};
    use tempfile::tempdir;
    use tower::ServiceExt;

    fn config(path: PathBuf) -> Config {
        Config {
            http_bind: "127.0.0.1:0".parse().unwrap(),
            udp_bind: "127.0.0.1:0".parse().unwrap(),
            management_bind: None,
            database_path: path,
            api_token: SecretString::from("token"),
            queue_limit: 10,
            shutdown_grace_seconds: 1,
            http_timeout_seconds: 15,
            http_concurrency_limit: 10,
            maintenance: MaintenanceConfig::default(),
            gateways: vec![GatewayConfig {
                name: "g".into(),
                id: "id".into(),
                host: "127.0.0.1".into(),
                http_base_url: None,
                event_password: "pass".into(),
                keepalive_ack: Default::default(),
                allowed_sources: vec!["127.0.0.1".parse::<IpAddr>().unwrap()],
                http_login: None,
                http_password: None,
                timeout_seconds: 1,
                status_poll_attempts: 1,
                lines: vec![LineConfig {
                    number: 1,
                    udp_port: Some(9991),
                    udp_password: Some("pass".into()),
                    http_enabled: false,
                }],
            }],
            webhooks: vec![],
        }
    }

    #[tokio::test]
    async fn api_requires_auth_and_enqueues() {
        let dir = tempdir().unwrap();
        let config = Arc::new(config(dir.path().join("db")));
        let db = Db::connect(&config.database_path, 0).await.unwrap();
        let app = router(AppState {
            config,
            db,
            metrics: Arc::new(Metrics::default()),
        });
        let body = r#"{"gateway":"g","line":1,"transport":"udp","to":"001","text":"hello"}"#;
        let unauthorized = app
            .clone()
            .oneshot(
                Request::post("/v1/messages")
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
        let response = app
            .oneshot(
                Request::post("/v1/messages")
                    .header("content-type", "application/json")
                    .header("authorization", "Bearer token")
                    .header("idempotency-key", "one")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert!(response.headers().contains_key("x-request-id"));
        assert!(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .len()
                > 10
        );
    }
}
