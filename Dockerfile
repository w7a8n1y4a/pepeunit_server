FROM --platform=$BUILDPLATFORM rust:1.100.0-slim-trixie AS rust-toolchain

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

FROM rust-toolchain AS rust-release-toolchain
ARG BUILDARCH
ARG TARGETARCH

RUN <<'SH'
set -eu
if [ "$BUILDARCH" = "$TARGETARCH" ]; then
    rust_target="$(rustc --print host-tuple)"
else
    case "$TARGETARCH" in
        amd64) gnu_arch=x86_64 ;;
        arm64) gnu_arch=aarch64 ;;
        *) printf 'Unsupported cross-compilation architecture: %s\n' "$TARGETARCH" >&2; exit 1 ;;
    esac
    rust_target="${gnu_arch}-unknown-linux-gnu"
    gnu_target="${gnu_arch}-linux-gnu"
    dpkg --add-architecture "$TARGETARCH"
    apt-get update --error-on=any
    apt-get install -y --no-install-recommends \
        "gcc-$gnu_target" "libc6-dev-${TARGETARCH}-cross" "libssl-dev:$TARGETARCH"
    rm -rf /var/lib/apt/lists/*
    rustup target add "$rust_target"
    mkdir -p .cargo
    cat > .cargo/config.toml <<CONFIG
[target.$rust_target]
linker = "$gnu_target-gcc"

[env]
TARGET_CC = "$gnu_target-gcc"
TARGET_AR = "$gnu_target-ar"
TARGET_PKG_CONFIG_ALLOW_CROSS = "1"
TARGET_PKG_CONFIG_LIBDIR = "/usr/lib/$gnu_target/pkgconfig"
CONFIG
fi
printf '%s\n' "$rust_target" > /usr/local/share/pepeunit-rust-target
SH

FROM rust-release-toolchain AS rust-binary
COPY --from=rust-source /src/ ./

RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=pepeunit-rust-${BUILDARCH}-${TARGETARCH},target=/src/target,sharing=locked \
    rust_target="$(cat /usr/local/share/pepeunit-rust-target)" \
 && cargo build --release --locked --bin pepeunit --target "$rust_target" \
 && install -D "target/$rust_target/release/pepeunit" /out/pepeunit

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

FROM scratch AS device-test-client
ADD --checksum=sha256:e86924ac34794c1c328bde9c65356a25624f07e05bfed30bcc6d626d1b2453cc https://test-files.pythonhosted.org/packages/39/16/0ddaf326fbfc755b3e3a450f830071ffb6b71607e20eb23705131e4ac841/pepeunit_client-1.5.3-py3-none-any.whl /pepeunit_client.whl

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
    python3 \
    python3-cryptography \
    python3-httpx \
    python3-paho-mqtt \
    python3-yaml \
 && apt-get autoremove -y \
 && mv /tmp/docker-clean /etc/apt/apt.conf.d/docker-clean

RUN --mount=type=bind,from=device-test-client,source=/pepeunit_client.whl,target=/tmp/pepeunit_client.whl \
    python3 -m zipfile -e /tmp/pepeunit_client.whl "$(python3 -c 'import sysconfig; print(sysconfig.get_path("purelib"))')" \
 && python3 -I -c 'import pepeunit_client; assert pepeunit_client.__version__ == "1.5.3"'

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
