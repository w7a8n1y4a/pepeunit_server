ARG ALPINE_VERSION=3.24
FROM alpine:${ALPINE_VERSION} AS runtime-base

FROM rust:1.100.1-alpine${ALPINE_VERSION} AS toolchain
WORKDIR /src
RUN apk add --no-cache gcc musl-dev openssl-dev pkgconf

ENV CARGO_HOME=/tmp/pepeunit-cargo \
    RUSTFLAGS="-C target-feature=-crt-static"

FROM toolchain AS builder
ARG PEPEUNIT_PREBUILT=0
COPY Cargo.toml Cargo.lock ./
COPY docker/build-dependencies.sh /tmp/build-dependencies.sh
RUN if [ "$PEPEUNIT_PREBUILT" = 0 ]; then sh /tmp/build-dependencies.sh; fi

COPY src/ ./src/
COPY migrations/ ./migrations/
COPY docker/ /out/
RUN if [ "$PEPEUNIT_PREBUILT" = 1 ]; then \
      test -x /out/pepeunit; \
    else \
      cargo build --locked --release --bin pepeunit \
        && install -D target/release/pepeunit /out/pepeunit \
        && rm -rf target /tmp/pepeunit-cargo; \
    fi

FROM runtime-base AS runtime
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
