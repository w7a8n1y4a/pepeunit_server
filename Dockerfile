ARG RUST_VERSION=1.100.1
ARG ALPINE_VERSION=3.24

FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-slim-trixie AS rust-toolchain

WORKDIR /src

RUN apt-get update --error-on=any \
 && apt-get install -y --no-install-recommends pkg-config libssl-dev \
 && rm -rf /var/lib/apt/lists/*

COPY rust-toolchain.toml ./
RUN rustup show

FROM scratch AS rust-source
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY migrations/ ./migrations/
COPY src/ ./src/
COPY tests/api_e2e/ ./tests/api_e2e/
COPY tests/load/*.rs ./tests/load/
COPY tests/data/yaml/load/ ./tests/data/yaml/load/

FROM --platform=$BUILDPLATFORM tonistiigi/xx:1.10.0 AS cross-tools

FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-alpine${ALPINE_VERSION} AS rust-binary
WORKDIR /src
COPY --from=cross-tools / /
RUN apk add --no-cache clang lld pkgconf

ARG TARGETPLATFORM
ARG BUILDARCH
ARG TARGETARCH
RUN xx-apk add --no-cache gcc musl-dev openssl-dev \
 && xx-cargo --setup-target-triple

COPY --from=rust-source /src/ ./
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=pepeunit-rust-musl-${BUILDARCH}-${TARGETARCH},target=/src/target,sharing=locked \
    XX_RUSTFLAGS="-C target-feature=-crt-static" CARGO_PROFILE_RELEASE_STRIP=symbols \
    CARGO_TARGET_DIR=/src/target xx-cargo install --path . --locked --no-track --bin pepeunit --root /out

FROM rust-source AS rust-test-source

COPY tests/unit/*.rs ./tests/unit/
COPY tests/integration/*.rs ./tests/integration/

FROM rust-toolchain AS rust-test-tools

ENV CARGO_INCREMENTAL=0

RUN apt-get update --error-on=any \
 && apt-get install -y --no-install-recommends git \
 && rm -rf /var/lib/apt/lists/*

FROM rust-test-tools AS rust-tests
COPY --from=rust-test-source /src/ ./
RUN cargo test --locked --lib --no-run

FROM rust-test-tools AS rust-coverage
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    rustup component add llvm-tools-preview && cargo install cargo-llvm-cov --version 0.9.2 --locked
COPY --from=rust-test-source /src/ ./

FROM rust-test-tools AS rust-security
COPY --from=rust-source /src/ ./

RUN cargo install cargo-deny --version 0.22.2 --locked
ENTRYPOINT ["cargo", "deny"]

FROM alpine:${ALPINE_VERSION} AS runtime
ARG APK_REFRESH=local

RUN printf 'Refreshing Alpine packages for build %s\n' "$APK_REFRESH" \
 && apk upgrade --no-cache \
 && apk add --no-cache ca-certificates git libgcc libssl3

WORKDIR /app

RUN addgroup -S -g 10001 pepeunit \
 && adduser -S -D -u 10001 -G pepeunit -h /home/pepeunit pepeunit \
 && mkdir -p /app/tmp/rust /app/repo_cache \
 && chown -R 10001:10001 /app/tmp /app/repo_cache

COPY --link --chmod=0755 --from=rust-binary /out/bin/pepeunit /app/bin/pepeunit
COPY --link --chmod=0755 entrypoint.sh ./entrypoint.sh
USER 10001:10001

CMD ["/app/bin/pepeunit", "serve"]
