#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export DOCKER_BUILDKIT=${DOCKER_BUILDKIT:-0}

image=${1:?image name and tag, --lint or --cleanup is required}
job=${CI_JOB_ID:?CI_JOB_ID is required}
project=${CI_PROJECT_ID:?CI_PROJECT_ID is required}
label=$project-$job
cache=pepeunit-release-cache-$project
toolchain_cache=pepeunit-build-toolchain:$project
toolchain=pepeunit-build-toolchain:$label
runtime_cache=pepeunit-build-runtime:$project
runtime=pepeunit-build-runtime:$label
builder=pepeunit-build-$label
lint_cache=pepeunit-build-lint:$project
lint=pepeunit-build-lint:$label

keep_image() {
    local id=$1 tag=$2 previous references
    previous=$(docker image inspect --format '{{.Id}}' "$tag" 2>/dev/null || true)
    docker image tag "$id" "$tag"
    if [[ -n "$previous" && "$previous" != "$id" ]]; then
        references=$(docker image inspect --format '{{len .RepoTags}}' "$previous" 2>/dev/null || true)
        if [[ "$references" == 0 ]]; then docker image rm "$previous" 2>/dev/null || true; fi
    fi
}

cleanup() {
    docker rm -f "$builder" >/dev/null 2>&1 || true
    docker image rm "$runtime" "$toolchain" "$lint" >/dev/null 2>&1 || true
    docker image prune --force --filter "label=org.pepeunit.ci.image=$label" >/dev/null
    docker image prune --force --filter "label=org.pepeunit.ci.runtime=$project" --filter until=24h >/dev/null
}

if [[ "$image" == --cleanup ]]; then
    cleanup
    exit
fi

context=$(mktemp -d)
finish() {
    local status=$?
    cleanup || true
    rm -rf -- "$context"
    return "$status"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

docker build --platform linux/amd64 --force-rm --pull \
    --target toolchain --tag "$toolchain" .
toolchain_id=$(docker image inspect --format '{{.Id}}' "$toolchain")
keep_image "$toolchain_id" "$toolchain_cache"

run=(docker run --rm --platform linux/amd64 --name "$builder"
    --mount "type=bind,source=$PWD,target=/source,readonly"
    --mount "type=volume,source=$cache,target=/cache"
    --env CARGO_HOME=/cache/cargo --env CARGO_BUILD_JOBS)

if [[ "$image" == --lint ]]; then
    docker build --platform linux/amd64 --force-rm --tag "$lint" \
        --build-arg "TOOLCHAIN=$toolchain" --file - "$context" <<'DOCKERFILE'
ARG TOOLCHAIN
FROM ${TOOLCHAIN}
RUN rustup component add rustfmt clippy
DOCKERFILE
    keep_image "$(docker image inspect --format '{{.Id}}' "$lint")" "$lint_cache"
    "${run[@]}" --env CARGO_TARGET_DIR=/tmp/target "$lint" sh -ec '
        cp -R /source/Cargo.toml /source/Cargo.lock /source/src /source/migrations .
        cargo fmt --all --check
        cargo clippy --locked --all-targets -- -D warnings
    '
    exit
fi

"${run[@]}" --mount "type=bind,source=$context,target=/out" \
    --env CARGO_TARGET_DIR=/cache/target \
    --env "PEPEUNIT_BUILD_TOOLCHAIN_ID=$toolchain_id" \
    "$toolchain" bash -e -o pipefail -c '
        exec 9>/cache/build.lock
        flock 9
        if [ "$(cat /cache/toolchain-id 2>/dev/null || true)" != "$PEPEUNIT_BUILD_TOOLCHAIN_ID" ]; then
            rm -rf -- "$CARGO_TARGET_DIR"
            printf "%s\n" "$PEPEUNIT_BUILD_TOOLCHAIN_ID" > /cache/toolchain-id
        fi
        limit_cache() {
            if [ -d "$CARGO_TARGET_DIR" ] &&
                [ "$(du -sk "$CARGO_TARGET_DIR" | cut -f1)" -gt 12582912 ]; then
                printf "%s\n" "Compiled Cargo artifacts exceeded 12 GiB, discarding them."
                rm -rf -- "$CARGO_TARGET_DIR"
            fi
        }
        trap limit_cache EXIT
        cp -R /source/Cargo.toml /source/Cargo.lock /source/src /source/migrations .
        cargo_arguments=(--locked --release --bin pepeunit
            --config profile.release.package.pepeunit.incremental=true
            --config profile.release.package.pepeunit.codegen-units=256)
        binary=$CARGO_TARGET_DIR/release/pepeunit
        source_id=$({
            printf "%s\0" "${cargo_arguments[@]}"
            find Cargo.toml Cargo.lock migrations src -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum
        } | sha256sum)
        if [ -x "$binary" ] && [ "$(cat "$CARGO_TARGET_DIR/source-id" 2>/dev/null || true)" = "$source_id" ]; then
            printf "%s\n" "Reusing the release binary for identical Rust sources."
        else
            rm -f -- "$CARGO_TARGET_DIR/source-id"
            cargo build "${cargo_arguments[@]}"
            printf "%s\n" "$source_id" > "$CARGO_TARGET_DIR/source-id"
        fi
        install -p "$binary" /out/pepeunit
        strip --strip-debug /out/pepeunit
    '

refresh=$(date -u +%F)
previous_refresh=$(docker image inspect --format '{{index .Config.Labels "org.pepeunit.ci.runtime-refresh"}}' \
    "$runtime_cache" 2>/dev/null || true)
pull=()
if [[ "$refresh" != "$previous_refresh" ]]; then pull+=(--pull); fi
docker build --platform linux/amd64 --force-rm "${pull[@]}" \
    --target runtime-base --tag "$runtime" --build-arg "PEPEUNIT_CI_PROJECT=$project" \
    --build-arg "PEPEUNIT_RUNTIME_REFRESH=$refresh" .
keep_image "$(docker image inspect --format '{{.Id}}' "$runtime")" "$runtime_cache"
docker build --platform linux/amd64 --force-rm --tag "$image" \
    --build-arg "RUNTIME=$runtime" --build-arg "PEPEUNIT_CI_JOB=$label" --file - "$context" <<'DOCKERFILE'
ARG RUNTIME
FROM ${RUNTIME}
COPY pepeunit /app/bin/pepeunit
ARG PEPEUNIT_CI_JOB
LABEL org.pepeunit.ci.image=$PEPEUNIT_CI_JOB
DOCKERFILE
