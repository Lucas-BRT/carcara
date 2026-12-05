FROM rust:1.99.1-slim-bookworm AS builder
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY migrations ./migrations
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/carcara /usr/local/bin/carcara
ENV CARCARA_BIND=0.0.0.0:3000
ENV CARCARA_DB=/data/carcara.db
VOLUME ["/data"]
EXPOSE 3000
CMD ["carcara"]
