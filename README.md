# goipd

`goipd` is a standalone Rust service for Hybertone/Dbltek GOIP1, GOIP4, GOIP8, and GOIP16 gateways. It receives authenticated gateway events over UDP, sends SMS using GOIP's UDP or HTTP protocols, stores asynchronous jobs in SQLite, and delivers signed webhooks.

## Run locally

Rust 1.85 or newer is required.

```bash
cp goipd.example.toml goipd.toml
# Replace every example secret and adjust the gateway inventory.
cargo run --release
```

Configuration comes from `goipd.toml`, or the path in `GOIPD_CONFIG`. Any secret may contain `env:VARIABLE_NAME`; startup fails if that variable is absent. `GOIPD_API_TOKEN` and `GOIPD_WEBHOOK_SECRET` directly override their configured values, while `GOIPD_HTTP_BIND`, `GOIPD_UDP_BIND`, and `GOIPD_DATABASE_PATH` override runtime locations. For HTTP sending, `host` may be a hostname/IP (HTTP is assumed) or an explicit URL.

```bash
curl --fail-with-body http://127.0.0.1:8080/v1/messages \
  -H 'Authorization: Bearer replace-me' \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-123' \
  -d '{"gateway":"office","line":1,"transport":"udp","to":"+380000000000","text":"Hello"}'
```

Poll `GET /v1/messages/{id}` with the same bearer token. `GET /health/live`, `GET /health/ready`, and `GET /metrics` are unauthenticated and should be network-restricted. Terminate TLS at a reverse proxy.

## Run with Docker Compose

The Compose stack starts directly in simulation mode and works with Docker Compose, Podman's Compose provider, or `podman-compose`. Create the local environment file and replace its API token:

```bash
cp .env.example .env
docker compose up --build -d
# Alternatively:
podman compose up --build -d
# Or, when installed separately:
podman-compose up --build -d
```

Follow startup logs with the matching Compose command and stop cleanly with `compose down`. SQLite data is retained in the `goipd-data` named volume; `compose down -v` intentionally deletes that data. The stack publishes HTTP on port `8080` and simulated inbound UDP on unprivileged port `13333` by default, both configurable in `.env`.

## Simulation mode

Use simulation mode to exercise the complete service without a physical GOIP gateway:

```bash
cargo run --release -- --simulate
```

The flag registers a temporary gateway named `simulator` with line `1`, starts compatible UDP and HTTP gateway emulators on loopback, and emits authenticated inbound gateway events every three seconds. Submit jobs through the normal API using either transport:

```bash
curl --fail-with-body http://127.0.0.1:8080/v1/messages \
  -H "Authorization: Bearer $GOIPD_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"gateway":"simulator","line":1,"transport":"udp","to":"001","text":"UDP simulation"}'

curl --fail-with-body http://127.0.0.1:8080/v1/messages \
  -H "Authorization: Bearer $GOIPD_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"gateway":"simulator","line":1,"transport":"http","to":"001","text":"HTTP simulation"}'
```

The Compose stack already supplies `--simulate`. The regular SQLite, API, metrics, and webhook paths remain active, so simulated jobs and inbound events are processed exactly like gateway traffic. Simulation binds local ports `19991/udp` and `18081/tcp` inside the container process and is intended only for development and verification.

## Gateway events

Configure GOIP to send events to `udp_bind`. Packets are accepted only when `id`, source IP, and `pass`/`password` match the inventory. Valid `REQ`, `STATE`, `RECORD`, `HANGUP`, `RECEIVE`, and `DELIVER` packets are acknowledged and durably published. Invalid packets receive no ACK. Phone and device identifiers remain strings, and credentials are redacted from storage, API output, logs, and webhooks.

## Webhooks

Delivery is at least once. Deduplicate with `event_id` or `X-Goipd-Event-Id`. Verify `X-Goipd-Signature` as `sha256=` plus the hex HMAC-SHA256 of `X-Goipd-Timestamp + "." + raw_body`. Failures retry with bounded exponential backoff; exhausted deliveries remain recorded in SQLite.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
cargo build --locked --release
```

See [`openapi.yaml`](openapi.yaml) for the API. SQLite is single-instance state; do not share one database between replicas.
