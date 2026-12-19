#!/usr/bin/env bash
set -euo pipefail

suite="${1:?Specify integration, coverage, api-e2e, or load}"
shift
project="pepeunit-tests-$$-$RANDOM"
compose=(docker compose --project-name "$project" --env-file /dev/null --file tests/compose.yaml)
network_file=
if [[ "${1:-}" == --subnet ]]; then
    subnet="${2:-}"
    [[ "$subnet" =~ ^[0-9a-fA-F.:]+/[0-9]{1,3}$ ]] || {
        printf 'Provide a Docker subnet in CIDR notation after --subnet\n' >&2
        exit 2
    }
    shift 2
    network_file=$(mktemp)
    printf 'networks:\n  default:\n    ipam:\n      config:\n        - subnet: "%s"\n' "$subnet" > "$network_file"
    compose+=(--file "$network_file")
fi
case "$suite" in
    coverage) compose+=(--file tests/compose.coverage.yaml --profile coverage --profile api-e2e) ;;
    api-e2e|load) compose+=(--profile api-e2e) ;;
esac
cleanup() {
    local status=0
    "${compose[@]}" down --volumes --rmi local --remove-orphans || status=$?
    if [[ "$suite" = coverage ]] && docker image inspect "$project-rust-coverage" >/dev/null 2>&1; then
        docker image rm "$project-rust-coverage" || status=$?
    fi
    if [[ -n "$network_file" ]]; then
        rm -f -- "$network_file"
    fi
    return "$status"
}
trap cleanup EXIT

start_storage() {
    printf '  Services  PostgreSQL, Redis, ClickHouse\n'
    "${compose[@]}" up -d --wait --wait-timeout 60 postgres redis clickhouse
}

start_api() {
    "${compose[@]}" up -d --wait --wait-timeout 60 emqx
    "${compose[@]}" run --rm --no-deps backend /app/bin/pepeunit migration-upgrade
    if [[ "$suite" = load ]]; then
        "${compose[@]}" exec -T postgres psql --username pepeunit --dbname pepeunit_test --set ON_ERROR_STOP=1 \
            --command "UPDATE instance_settings SET pu_http_limit_mode = 'observe'"
    else
        if ! "${compose[@]}" up -d --wait --wait-timeout 120 peer-emqx peer-redis; then
            "${compose[@]}" logs --tail 60 peer-emqx peer-redis
            return 1
        fi
        "${compose[@]}" exec -T postgres psql --username pepeunit --dbname pepeunit_test --set ON_ERROR_STOP=1 \
            --command 'CREATE DATABASE pepeunit_peer'
        "${compose[@]}" run --rm --no-deps peer /app/bin/pepeunit migration-upgrade
        "${compose[@]}" up -d --no-deps peer
    fi
    "${compose[@]}" up -d --no-deps backend nginx
    if ! "${compose[@]}" run --rm --no-deps backend /app/bin/pepeunit test-api-e2e --wait --bootstrap-owner; then
        "${compose[@]}" logs --tail 100 backend nginx emqx
        return 1
    fi
}

run_api_e2e() {
    if ! "${compose[@]}" run --rm --no-deps backend /app/bin/pepeunit test-api-e2e \
        --wait --isolated-instance "$@"; then
        "${compose[@]}" logs --tail 150 backend nginx emqx peer peer-emqx
        return 1
    fi
}

printf '\nPreparing %s tests in isolated Compose project %s\n' "$suite" "$project"

case "$suite" in
    coverage)
        mkdir -p target/coverage
        rm -f target/coverage/cobertura.xml target/coverage/summary.json
        DOCKER_BUILDKIT="${DOCKER_BUILDKIT:-0}" docker build \
            --file docker/coverage.Dockerfile --tag "$project-rust-coverage" .
        docker image tag "$project-rust-coverage" "pepeunit-coverage-cache:${CI_PROJECT_ID:-local}"
        start_storage
        "${compose[@]}" up -d --no-deps rust-coverage
        "${compose[@]}" exec -T rust-coverage sh -ec 'cargo fmt --all --check
            cargo clippy --offline --locked --all-targets -- -D warnings
            cargo llvm-cov run --offline --locked --bin pepeunit --no-report -- test-module
            LLVM_PROFILE_FILE="$CARGO_LLVM_COV_TARGET_DIR/integration-%m.profraw" \
                "$CARGO_LLVM_COV_TARGET_DIR/debug/pepeunit" test-integration --isolated-instance
            install "$CARGO_LLVM_COV_TARGET_DIR/debug/pepeunit" /app/bin/pepeunit'
        start_api
        run_api_e2e --require-case mqtt_to_data_pipe_storage \
            --require-case federation_pages_and_peer_scan \
            --require-case federation_rejects_private_peer
        "${compose[@]}" stop backend peer
        "${compose[@]}" exec -T rust-coverage sh -ec '
            for server in backend peer; do
                set -- "$CARGO_LLVM_COV_TARGET_DIR/$server-"*.profraw
                if [ ! -s "$1" ]; then
                    printf "Missing coverage profile for %s\n" "$server" >&2
                    exit 1
                fi
            done
            set -- --ignore-filename-regex "(^|/)src/tests/"
            cargo llvm-cov report "$@" --cobertura --output-path /coverage/cobertura.xml
            cargo llvm-cov report "$@" --json --summary-only --output-path /coverage/summary.json
            cargo llvm-cov report "$@"'
        ;;
    integration)
        start_storage
        docker build -t "$project-integration" .
        "${compose[@]}" run --rm --no-deps integration \
            /app/bin/pepeunit test-integration --isolated-instance
        ;;
    api-e2e|load)
        docker build -t "$project-backend" .
        start_storage
        start_api
        if [[ "$suite" = load ]]; then
            load_env=()
            for name in PU_TEST_LOAD_MQTT_{UNIT_COUNT,RPS,DURATION}; do
                if [[ -v "$name" ]]; then
                    load_env+=(--env "$name")
                fi
            done
            "${compose[@]}" run --rm --no-deps \
                --env PU_TEST_API_E2E_BASE_URL=http://backend:5000/api/v1 \
                backend /app/bin/pepeunit test-load-rest \
                --users "${PU_TEST_LOAD_REST_USERS:-40}" --spawn-rate "${PU_TEST_LOAD_REST_SPAWN_RATE:-10}" \
                --duration "${PU_TEST_LOAD_REST_DURATION:-15}" --rps 120 "$@"
            if ! "${compose[@]}" run --rm --no-deps --env PEPEUNIT_LOAD_ISOLATED_STORAGE=1 \
                "${load_env[@]}" backend /app/bin/pepeunit test-load-mqtt; then
                "${compose[@]}" logs --tail 100 backend nginx emqx
                exit 1
            fi
            exit
        fi
        api_args=()
        if [[ "${1:-}" = isolated ]]; then
            api_args+=(--case bulk_firmware)
            shift
        fi
        api_args+=("$@")
        run_api_e2e "${api_args[@]}"
        ;;
    *)
        printf 'Unknown test suite %s\n' "$suite" >&2
        exit 2
        ;;
esac
