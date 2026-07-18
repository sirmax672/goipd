FROM rust:1.85-bookworm AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home /var/lib/goipd goipd \
    && install -d -o goipd -g goipd /var/lib/goipd /etc/goipd
COPY --from=builder /build/target/release/goipd /usr/local/bin/goipd
USER goipd
ENV GOIPD_CONFIG=/etc/goipd/goipd.toml
VOLUME ["/var/lib/goipd"]
EXPOSE 8080/tcp 333/udp
ENTRYPOINT ["/usr/local/bin/goipd"]

