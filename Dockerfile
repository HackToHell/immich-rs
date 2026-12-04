# Multi-stage production Dockerfile for immich-rs
FROM rust:1.90-bookworm AS builder

WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config libssl-dev clang cmake \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY migrations ./migrations
COPY crates ./crates

RUN cargo build --release --bin immich-rs

FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl ffmpeg postgresql-client tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -m -u 10001 immich

COPY --from=builder /src/target/release/immich-rs /usr/local/bin/immich-rs

RUN mkdir -p /data/immich-rs /mnt/legacy-immich \
    && chown -R immich:immich /data/immich-rs

USER immich
ENV IMMICH_BIND_ADDR=0.0.0.0:2283 \
    IMMICH_MEDIA_LOCATION=/data/immich-rs \
    IMMICH_LOG_LEVEL=info \
    IMMICH_LOG_FORMAT=json

EXPOSE 2283

HEALTHCHECK --interval=15s --timeout=5s --retries=5 \
    CMD curl -fsS http://127.0.0.1:2283/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/immich-rs"]
CMD ["serve"]
