ARG ALPINE_VERSION=3.24
FROM rust:1.100.1-alpine${ALPINE_VERSION} AS builder
WORKDIR /src
RUN apk add --no-cache gcc musl-dev openssl-dev pkgconf

ENV CARGO_HOME=/tmp/pepeunit-cargo \
    RUSTFLAGS="-C target-feature=-crt-static"
COPY Cargo.toml Cargo.lock ./
COPY docker/build-dependencies.sh /tmp/build-dependencies.sh
RUN sh /tmp/build-dependencies.sh

COPY src/ ./src/
COPY migrations/ ./migrations/
RUN cargo build --locked --release --bin pepeunit \
 && install -D target/release/pepeunit /out/pepeunit \
 && rm -rf target /tmp/pepeunit-cargo

FROM alpine:${ALPINE_VERSION} AS runtime
ARG APK_REFRESH=local
WORKDIR /app
RUN apk upgrade --no-cache \
 && apk add --no-cache ca-certificates libgcc libssl3 \
 && addgroup -S -g 10001 pepeunit \
 && adduser -S -D -u 10001 -G pepeunit pepeunit \
 && install -d -o 10001 -g 10001 tmp/rust
COPY --from=builder /out/pepeunit /app/bin/pepeunit
COPY entrypoint.sh ./
RUN chmod 0755 entrypoint.sh
USER 10001:10001
CMD ["/app/bin/pepeunit", "serve"]
