# syntax=docker/dockerfile:1
FROM rust:1.100-slim-bookworm AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock LICENSE ./
COPY crates ./crates
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target \
    cargo build --locked --release -p linkedflow -p linkedflow-server --features linkedflow-server/s3 && \
    cp target/release/linkedflow /linkedflow && \
    cp target/release/linkedflow-server /linkedflow-server

FROM debian:bookworm-slim
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /linkedflow /usr/local/bin/linkedflow
COPY --from=builder /linkedflow-server /usr/local/bin/linkedflow-server
RUN ln -s linkedflow /usr/local/bin/lf && mkdir /store && chown 10001:10001 /store
USER 10001:10001
ENV LF_DATA=/store LF_LISTEN=0.0.0.0:7484
EXPOSE 7484
STOPSIGNAL SIGTERM
ENTRYPOINT ["linkedflow-server"]
