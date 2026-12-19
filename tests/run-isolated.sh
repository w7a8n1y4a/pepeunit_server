#!/usr/bin/env bash
set -euo pipefail

suite="${1:?Specify ci, integration, coverage, api-e2e, or load}"
shift
case "$suite" in
    ci|integration|coverage|api-e2e|load) ;;
    *) printf 'Unknown test suite %s\n' "$suite" >&2; exit 2 ;;
esac

image=
subnet=
cleanup_only=false
while (($#)); do
    case "$1" in
        --image)
            image="${2:?Specify an existing Docker image after --image}"
            shift 2
            ;;
        --subnet)
            subnet="${2:-}"
            if [[ ! "$subnet" =~ ^[0-9a-fA-F.:]+/[0-9]{1,3}$ ]]; then
                printf 'Provide a Docker subnet in CIDR notation after --subnet\n' >&2
                exit 2
            fi
            shift 2
            ;;
        --cleanup-only) cleanup_only=true; shift ;;
        *) break ;;
    esac
done
if [[ "$suite" = coverage && -n "$image" ]]; then
    printf 'Coverage requires an instrumented executable. Use --image with the other suites.\n' >&2
    exit 2
fi

if [[ ${CI_JOB_ID:-} =~ ^[0-9]+$ ]]; then
    project="pepeunit-tests-ci-$CI_JOB_ID"
elif "$cleanup_only"; then
    printf 'Cleanup requires a numeric CI_JOB_ID\n' >&2
    exit 2
else
    project="pepeunit-tests-$$-$RANDOM"
fi

export PEPEUNIT_TEST_IMAGE="${image:-$project-backend}"
compose=(docker compose --project-name "$project" --env-file /dev/null --file tests/compose.yaml)
case "$suite" in
    coverage) compose+=(--file tests/compose.coverage.yaml --profile api-e2e) ;;
    ci|api-e2e|load) compose+=(--profile api-e2e) ;;
esac
network_file=
compose_started=false
owned_image=
local_builder=false
cleanup() {
    local status=$?
    trap - EXIT INT TERM
    if "$compose_started" && ! "${compose[@]}" down --volumes --remove-orphans; then
        if ((status == 0)); then status=1; fi
    fi
    if [[ -n "$owned_image" ]] && docker image inspect "$owned_image" >/dev/null 2>&1; then
        if ! docker image rm "$owned_image" && ((status == 0)); then status=1; fi
    fi
    if "$local_builder"; then
        if ! CI_PROJECT_ID=local CI_JOB_ID="$project" bash docker/build-ci-image.sh --cleanup && ((status == 0)); then
            status=1
        fi
    fi
    if [[ -n "$network_file" ]]; then
        rm -f -- "$network_file"
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if "$cleanup_only"; then
    compose_started=true
    if [[ -z "$image" && "$suite" != coverage ]]; then
        owned_image="$project-backend"
        if [[ $(uname -m) = x86_64 ]]; then local_builder=true; fi
    fi
    exit 0
fi

if [[ -n "$subnet" ]]; then
    network_file=$(mktemp)
    printf 'networks:\n  default:\n    ipam:\n      config:\n        - subnet: "%s"\n' "$subnet" > "$network_file"
    compose+=(--file "$network_file")
fi

prepare_backend() {
    if [[ -n "$image" ]]; then
        if ! docker image inspect "$image" >/dev/null 2>&1; then
            printf 'Docker image %s is missing locally. Pull or build it before running tests.\n' "$image" >&2
            return 1
        fi
    else
        owned_image="$PEPEUNIT_TEST_IMAGE"
        if [[ $(uname -m) = x86_64 ]]; then
            local_builder=true
            CI_PROJECT_ID=local CI_JOB_ID="$project" bash docker/build-ci-image.sh "$owned_image"
        else
            docker build --tag "$owned_image" .
        fi
    fi
}

start_storage() {
    printf '  Services  PostgreSQL, Redis, ClickHouse\n'
    compose_started=true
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

run_required_api_e2e() {
    run_api_e2e --require-case mqtt_to_data_pipe_storage \
        --require-case federation_pages_and_peer_scan \
        --require-case federation_rejects_private_peer "$@"
}

printf '\nPreparing %s tests in isolated Compose project %s\n' "$suite" "$project"

case "$suite" in
    coverage)
        mkdir -p target/coverage
        rm -f target/coverage/cobertura.xml target/coverage/summary.json
        tools_image="pepeunit-coverage-tools:${CI_PROJECT_ID:-local}"
        previous_tools=$(docker image inspect --format '{{.Id}}' "$tools_image" 2>/dev/null || true)
        DOCKER_BUILDKIT="${DOCKER_BUILDKIT:-0}" docker build \
            --file docker/coverage.Dockerfile --tag "$tools_image" .
        current_tools=$(docker image inspect --format '{{.Id}}' "$tools_image")
        if [[ -n "$previous_tools" && "$previous_tools" != "$current_tools" ]]; then
            docker image rm "$previous_tools" || true
        fi
        docker image rm "pepeunit-coverage-cache:${CI_PROJECT_ID:-local}" >/dev/null 2>&1 || true
        start_storage
        "${compose[@]}" up -d --no-deps integration
        "${compose[@]}" exec -T integration sh -ec '
            cargo llvm-cov run --locked --bin pepeunit --no-report -- test-module
            LLVM_PROFILE_FILE="$CARGO_LLVM_COV_TARGET_DIR/integration-%m.profraw" \
                "$CARGO_LLVM_COV_TARGET_DIR/debug/pepeunit" test-integration --isolated-instance
            install "$CARGO_LLVM_COV_TARGET_DIR/debug/pepeunit" /app/bin/pepeunit'
        start_api
        run_required_api_e2e "$@"
        "${compose[@]}" stop backend peer
        "${compose[@]}" exec -T integration sh -ec '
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
        prepare_backend
        start_storage
        "${compose[@]}" run --rm --no-deps integration \
            /app/bin/pepeunit test-integration --isolated-instance
        ;;
    ci)
        prepare_backend
        start_storage
        "${compose[@]}" run --rm --no-deps integration /app/bin/pepeunit test-module
        "${compose[@]}" run --rm --no-deps integration /app/bin/pepeunit test-integration --isolated-instance
        start_api
        run_required_api_e2e "$@"
        ;;
    api-e2e|load)
        prepare_backend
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
esac
