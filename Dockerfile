FROM rust:1.100.0-slim-trixie AS rust-toolchain

WORKDIR /src

RUN apt-get update --error-on=any \
 && apt-get install -y --no-install-recommends pkg-config libssl-dev \
 && rm -rf /var/lib/apt/lists/*

COPY rust-toolchain.toml ./
RUN rustup show

FROM rust-toolchain AS rust-source
COPY Cargo.toml Cargo.lock ./
COPY migrations/ ./migrations/
COPY src/ ./src/
COPY tests/api_e2e/ ./tests/api_e2e/
COPY tests/load/*.rs ./tests/load/
COPY tests/data/yaml/load/ ./tests/data/yaml/load/

FROM rust-source AS rust-binary

ARG TARGETARCH
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=pepeunit-rust-${TARGETARCH},target=/src/target,sharing=locked \
    cargo build --release --locked --bin pepeunit && install -D target/release/pepeunit /out/pepeunit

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

FROM rust-source AS rust-security

RUN cargo install cargo-deny --version 0.22.2 --locked
ENTRYPOINT ["cargo", "deny"]

FROM debian:trixie-slim AS runtime
ARG TARGETARCH
ARG APT_REFRESH=local

RUN --mount=type=cache,id=apt-trixie-${TARGETARCH},target=/var/cache/apt,sharing=locked \
    --mount=type=cache,id=apt-lists-trixie-${TARGETARCH},target=/var/lib/apt/lists,sharing=locked \
    printf 'Refreshing Debian packages for build %s\n' "$APT_REFRESH" \
 && mv /etc/apt/apt.conf.d/docker-clean /tmp/docker-clean \
 && apt-get update --error-on=any \
 && apt-get upgrade -y \
 && apt-get install -y --no-install-recommends \
    git \
    ca-certificates \
    libssl3t64 \
 && apt-get autoremove -y \
 && mv /tmp/docker-clean /etc/apt/apt.conf.d/docker-clean

WORKDIR /app

RUN rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 pepeunit \
 && useradd --uid 10001 --gid 10001 --create-home --home-dir /home/pepeunit pepeunit \
 && mkdir -p /app/tmp/rust /app/repo_cache \
 && chown -R pepeunit:pepeunit /app/tmp /app/repo_cache

COPY --link --chmod=0755 --from=rust-binary /out/pepeunit /app/bin/pepeunit
COPY --link --chmod=0755 entrypoint.sh ./entrypoint.sh
USER 10001:10001

CMD ["/app/bin/pepeunit", "serve"]
