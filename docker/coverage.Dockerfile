FROM rust:1.100.1-trixie
WORKDIR /src
ENV RUSTUP_TOOLCHAIN=1.100.1
RUN set -eu; \
    for attempt in 1 2 3; do \
      if rustup component add llvm-tools-preview; then break; fi; \
      test "$attempt" -lt 3 || exit 1; \
      sleep "$attempt"; \
    done; \
    arch=$(uname -m); \
    case "$arch" in \
      x86_64) digest=1e0ed5c64f11e9217f7b9d7c776b3125eab26f27d49313919c909881a2fc7cff ;; \
      aarch64) digest=150331cd34177e52ec9aed2e32dfe624714030752b5436595281af15c778e38e ;; \
      *) exit 1 ;; \
    esac; \
    archive="cargo-llvm-cov-$arch-unknown-linux-gnu.tar.gz"; \
    curl -fsSL --retry 3 --retry-all-errors -o "/tmp/$archive" \
      "https://github.com/taiki-e/cargo-llvm-cov/releases/download/v0.9.2/$archive"; \
    printf '%s  %s\n' "$digest" "/tmp/$archive" | sha256sum --check --quiet; \
    tar -xzf "/tmp/$archive" -C /usr/local/cargo/bin cargo-llvm-cov; \
    rm "/tmp/$archive"
