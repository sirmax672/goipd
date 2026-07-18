FROM rust:1.97-bookworm AS builder
ARG GOIPD_BUILD_REVISION=unknown
ENV GOIPD_BUILD_REVISION=${GOIPD_BUILD_REVISION}
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY migrations ./migrations
COPY src ./src
RUN cargo build --locked --release

FROM debian:bookworm-slim
ARG GOIPD_BUILD_REVISION=unknown
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home /var/lib/goipd goipd \
    && install -d -o goipd -g goipd /var/lib/goipd /etc/goipd
COPY --from=builder /build/target/release/goipd /usr/local/bin/goipd
USER goipd
ENV GOIPD_CONFIG=/etc/goipd/goipd.toml
LABEL org.opencontainers.image.source="https://github.com/RustedBytes/goipd" \
      org.opencontainers.image.revision="${GOIPD_BUILD_REVISION}"
VOLUME ["/var/lib/goipd"]
EXPOSE 8080/tcp 9090/tcp 333/udp
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/usr/local/bin/goipd", "healthcheck", "--url", "http://127.0.0.1:8080/health/ready"]
ENTRYPOINT ["/usr/local/bin/goipd"]
