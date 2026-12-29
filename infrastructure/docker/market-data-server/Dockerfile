# syntax=docker/dockerfile:1
FROM rust:1.99.1-bookworm@sha256:e6f2cff35d0f309acf8433b4f05878ed77092602c5065cc81801177da0bb3a9c AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock rust-toolchain.toml rustfmt.toml ./
COPY crates/ crates/
COPY services/ services/
COPY tools/market-bench/ tools/market-bench/
COPY configs/kraken.toml configs/kraken.toml
COPY configs/default.toml configs/default.toml
COPY docs/openapi.json docs/openapi.json
COPY infrastructure/migrations/metadata/*.sql infrastructure/migrations/metadata/
RUN cargo build --release --locked -p market-data-server -p market-event-console -p market-kraken

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl libgcc-s1 libstdc++6 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 mdse \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin mdse \
    && install -d -o 10001 -g 10001 -m 0750 /var/lib/mdse \
    && install -d -m 0755 /etc/mdse
COPY --from=builder /build/target/release/market-data-server /usr/local/bin/market-data-server
COPY configs/production.toml /etc/mdse/production.toml
ENV MARKET_CONFIG_PATH=/etc/mdse/production.toml
WORKDIR /var/lib/mdse
USER 10001:10001
EXPOSE 8080
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=10s --timeout=3s --start-period=30s --retries=3 \
    CMD curl --fail --silent --show-error --max-time 2 http://127.0.0.1:8080/health/ready >/dev/null || exit 1
ENTRYPOINT ["/usr/local/bin/market-data-server"]
