#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

image=${1:?image name and tag are required}
job=${CI_JOB_ID:?CI_JOB_ID is required}
project=${CI_PROJECT_ID:?CI_PROJECT_ID is required}
cache=pepeunit-release-cache-$project
toolchain=pepeunit-build-toolchain:$project
builder=pepeunit-build-$job
context=$(mktemp -d)

cleanup() {
    docker rm -f "$builder" >/dev/null 2>&1 || true
    rm -rf -- "$context"
}
trap cleanup EXIT

cp -- Dockerfile entrypoint.sh Cargo.toml Cargo.lock "$context/"
cp -R -- docker migrations src "$context/"
docker build --platform linux/amd64 --force-rm --pull \
    --target toolchain -t "$toolchain" "$context"
toolchain_id=$(docker image inspect --format '{{.Id}}' "$toolchain")
docker run --platform linux/amd64 --name "$builder" \
    --mount "type=bind,source=$context,target=/source,readonly" \
    --mount "type=volume,source=$cache,target=/cache" \
    --env CARGO_HOME=/cache/cargo --env CARGO_TARGET_DIR=/cache/target \
    --env "PEPEUNIT_BUILD_TOOLCHAIN_ID=$toolchain_id" \
    "$toolchain" sh -ec '
        if [ "$(cat /cache/toolchain-id 2>/dev/null || true)" != "$PEPEUNIT_BUILD_TOOLCHAIN_ID" ]; then
            rm -rf -- "$CARGO_TARGET_DIR"
            printf "%s\n" "$PEPEUNIT_BUILD_TOOLCHAIN_ID" > /cache/toolchain-id
        fi
        cp -R /source/Cargo.toml /source/Cargo.lock /source/src /source/migrations .
        cargo build --locked --release --bin pepeunit \
            --config profile.release.package.pepeunit.incremental=true \
            --config profile.release.package.pepeunit.codegen-units=256
    '

docker cp "$builder:/cache/target/release/pepeunit" "$context/docker/pepeunit"
docker build --platform linux/amd64 --force-rm \
    --build-arg "APK_REFRESH=$job" --build-arg PEPEUNIT_PREBUILT=1 \
    -t "$image" "$context"
