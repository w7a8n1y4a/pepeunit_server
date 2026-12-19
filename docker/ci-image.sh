#!/usr/bin/env bash
set -euo pipefail

mode=${1:?Specify pull, pull-for-job, push, or cleanup}
reference=${2:?Image reference is required}

if [[ "$mode" == cleanup ]]; then
    docker image rm "$reference" 2>/dev/null || true
    exit 0
fi

config=$(mktemp -d)
trap 'rm -rf -- "$config"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf '%s\n' "${CI_REGISTRY_PASSWORD:-${CI_ACCESS_TOKEN:?}}" |
    docker --config "$config" login --username "${CI_REGISTRY_USER:-${CI_REGISTRY_USER_MAIN:?}}" \
        --password-stdin "${CI_REGISTRY:?}"

lock_image_cache() {
    local directory="${XDG_CACHE_HOME:-$HOME/.cache}/pepeunit"
    mkdir -p "$directory"
    exec 9>"$directory/registry-${CI_PROJECT_ID:?}.lock"
    flock 9
}

keep_runtime_image() {
    local tag="pepeunit-ci-cache/${CI_PROJECT_ID:?}:runtime" previous references
    previous=$(docker image inspect --format '{{.Id}}' "$tag" 2>/dev/null || true)
    docker image tag "$reference" "$tag"
    if [[ -n "$previous" ]]; then
        references=$(docker image inspect --format '{{len .RepoTags}}' "$previous" 2>/dev/null || true)
        if [[ "$references" == 0 ]]; then
            docker image rm "$previous" 2>/dev/null || true
        fi
    fi
}

case "$mode" in
    pull)
        docker --config "$config" pull "$reference"
        ;;
    push)
        docker --config "$config" push "$reference"
        lock_image_cache
        keep_runtime_image
        ;;
    pull-for-job)
        alias=${3:?Job image alias is required}
        lock_image_cache
        docker --config "$config" pull "$reference"
        docker image tag "$reference" "$alias"
        keep_runtime_image
        docker image rm "$reference" 2>/dev/null || true
        ;;
    *)
        printf 'Unknown image operation: %s\n' "$mode" >&2
        exit 2
        ;;
esac
