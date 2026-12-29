FROM rust:1.100.1-trixie AS builder
WORKDIR /src
RUN dpkg --add-architecture arm64 \
 && apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    gcc-aarch64-linux-gnu libc6-dev-arm64-cross libssl-dev:arm64 pkg-config protobuf-compiler \
 && rm -rf /var/lib/apt/lists/* \
 && rustup target add aarch64-unknown-linux-gnu \
 && groupadd --gid 10001 pepeunit \
 && useradd --uid 10001 --gid 10001 --create-home pepeunit \
 && install -d -o 10001 -g 10001 /src /out

ENV CARGO_HOME=/tmp/pepeunit-cargo \
    CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
    CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc \
    AR_aarch64_unknown_linux_gnu=aarch64-linux-gnu-ar \
    CFLAGS_aarch64_unknown_linux_gnu=-I/usr/include/aarch64-linux-gnu \
    PKG_CONFIG_ALLOW_CROSS=1 \
    PKG_CONFIG_LIBDIR_aarch64_unknown_linux_gnu=/usr/lib/aarch64-linux-gnu/pkgconfig

USER 10001:10001
COPY Cargo.toml Cargo.lock ./
COPY docker/build-dependencies.sh /tmp/build-dependencies.sh
RUN sh /tmp/build-dependencies.sh --target aarch64-unknown-linux-gnu

COPY src/ ./src/
COPY migrations/ ./migrations/
RUN cargo build --locked --release --bin pepeunit --target aarch64-unknown-linux-gnu \
 && install -D target/aarch64-unknown-linux-gnu/release/pepeunit /out/pepeunit \
 && aarch64-linux-gnu-readelf -h /out/pepeunit | grep -Eq 'Machine:[[:space:]]+AArch64' \
 && rm -rf target /tmp/pepeunit-cargo

FROM scratch
COPY --from=builder /out/pepeunit /pepeunit
USER 10001:10001
