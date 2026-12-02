ARG ALPINE_VERSION=3.24
FROM rust:1.100.1-alpine${ALPINE_VERSION} AS builder
WORKDIR /src
RUN apk add --no-cache gcc musl-dev openssl-dev pkgconf

COPY Cargo.toml Cargo.lock ./
COPY src/ ./src/
COPY migrations/ ./migrations/
RUN --mount=type=cache,id=pepeunit-cargo,target=/cargo-cache \
    --mount=type=cache,id=pepeunit-target,target=/src/target,sharing=locked \
    find src migrations -type f -exec touch {} + \
 && CARGO_HOME=/cargo-cache CARGO_PROFILE_RELEASE_STRIP=symbols RUSTFLAGS="-C target-feature=-crt-static" \
    cargo build --locked --release --bin pepeunit \
      --config profile.release.package.pepeunit.incremental=true \
      --config profile.release.package.pepeunit.codegen-units=256 \
 && install -D target/release/pepeunit /out/pepeunit

FROM alpine:${ALPINE_VERSION} AS runtime
ARG APK_REFRESH=local
WORKDIR /app
RUN apk upgrade --no-cache \
 && apk add --no-cache ca-certificates git libgcc libssl3 \
 && addgroup -S -g 10001 pepeunit \
 && adduser -S -D -u 10001 -G pepeunit pepeunit \
 && install -d -o 10001 -g 10001 tmp/rust repo_cache
COPY --from=builder /out/pepeunit /app/bin/pepeunit
COPY --chmod=0755 entrypoint.sh ./
USER 10001:10001
CMD ["/app/bin/pepeunit", "serve"]
