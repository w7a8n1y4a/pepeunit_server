FROM rust:1.100.1-trixie
WORKDIR /src
COPY rust-toolchain.toml ./
RUN set -eu; \
    rustup component add llvm-tools-preview; \
    arch=$(uname -m); \
    case "$arch" in \
      x86_64) digest=1e0ed5c64f11e9217f7b9d7c776b3125eab26f27d49313919c909881a2fc7cff ;; \
      aarch64) digest=150331cd34177e52ec9aed2e32dfe624714030752b5436595281af15c778e38e ;; \
      *) exit 1 ;; \
    esac; \
    archive="cargo-llvm-cov-$arch-unknown-linux-gnu.tar.gz"; \
    curl -fsSL --retry 3 -o "/tmp/$archive" \
      "https://github.com/taiki-e/cargo-llvm-cov/releases/download/v0.9.2/$archive"; \
    printf '%s  %s\n' "$digest" "/tmp/$archive" | sha256sum --check --quiet; \
    tar -xzf "/tmp/$archive" -C /usr/local/cargo/bin cargo-llvm-cov; \
    rm "/tmp/$archive"

ENV CARGO_TARGET_DIR=/tmp/target \
    CARGO_LLVM_COV_TARGET_DIR=/tmp/coverage-target
COPY Cargo.toml Cargo.lock ./
RUN set -eu; \
    mkdir -p src/frameworks; \
    printf 'fn main() {}\n' > src/main.rs; \
    cp src/main.rs src/frameworks/build.rs; \
    touch src/lib.rs; \
    cargo clippy --locked --all-targets -- -D warnings; \
    cargo llvm-cov run --locked --bin pepeunit --no-report; \
    cargo clean --package pepeunit; \
    cargo clean --target-dir "$CARGO_LLVM_COV_TARGET_DIR" --package pepeunit; \
    rm -r src; \
    rm -f "$CARGO_LLVM_COV_TARGET_DIR"/*.profraw
