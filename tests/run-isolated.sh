#!/usr/bin/env bash
set -euo pipefail

suite="${1:?Specify module, integration, or api-e2e}"
project="pepeunit-tests-$$-$RANDOM"
compose=(docker compose --project-name "$project" --env-file /dev/null --file tests/compose.yaml)
if [[ "$suite" = api-e2e ]]; then
    compose+=(--profile api-e2e)
fi
trap '"${compose[@]}" down --volumes --rmi local --remove-orphans' EXIT

case "$suite" in
    module)
        "${compose[@]}" run --build --rm --no-deps python-tests make test-module
        ;;
    integration)
        "${compose[@]}" up -d --wait --wait-timeout 60 postgres redis clickhouse
        "${compose[@]}" run --build --rm --no-deps python-tests \
            uv run --locked -m pytest -q --tb=short -p no:asyncio tests/integration
        "${compose[@]}" run --rm --no-deps go-tests
        ;;
    api-e2e)
        api_args="--wait --isolated-instance"
        if [[ "${2:-}" = isolated ]]; then
            api_args+=" -m isolated"
        fi
        "${compose[@]}" up -d --wait --wait-timeout 60 postgres redis clickhouse emqx
        "${compose[@]}" run --build --rm --no-deps python-tests \
            uv run --locked -m tests.integration.bootstrap
        "${compose[@]}" up -d --build backend
        if ! "${compose[@]}" run --rm --no-deps python-tests \
            make test-api-e2e "API_E2E_ARGS=$api_args"; then
            "${compose[@]}" logs backend
            exit 1
        fi
        ;;
    *)
        printf 'Unknown test suite %s\n' "$suite" >&2
        exit 2
        ;;
esac
