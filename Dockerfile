FROM rust:1.100.1-trixie AS toolchain
WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*

FROM debian:trixie-slim AS runtime-base
ARG PEPEUNIT_CI_PROJECT=local
ARG PEPEUNIT_RUNTIME_REFRESH=local
LABEL org.pepeunit.ci.runtime=$PEPEUNIT_CI_PROJECT \
      org.pepeunit.ci.runtime-refresh=$PEPEUNIT_RUNTIME_REFRESH
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends ca-certificates libssl3t64 wget \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --gid 10001 pepeunit \
 && useradd --uid 10001 --gid 10001 --no-create-home --no-log-init pepeunit \
 && install -d -o 10001 -g 10001 /app/tmp/rust /app/federation
WORKDIR /app
COPY entrypoint.sh ./
RUN chmod 0755 entrypoint.sh
USER 10001:10001
CMD ["/app/bin/pepeunit", "serve"]

FROM toolchain AS builder
COPY Cargo.toml Cargo.lock ./
COPY docker/build-dependencies.sh /tmp/build-dependencies.sh
RUN sh /tmp/build-dependencies.sh
COPY src/ ./src/
COPY migrations/ ./migrations/
RUN cargo build --locked --release --bin pepeunit \
      --config profile.release.package.pepeunit.codegen-units=256 \
 && install -D target/release/pepeunit /out/pepeunit \
 && strip --strip-debug /out/pepeunit \
 && rm -rf target

FROM runtime-base
COPY --from=builder /out/pepeunit /app/bin/pepeunit
