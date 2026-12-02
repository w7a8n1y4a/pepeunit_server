#!/usr/bin/env bash
set -euo pipefail

suite="${1:?Specify integration, coverage, api-e2e, or load}"
project="pepeunit-tests-$$-$RANDOM"
compose=(docker compose --project-name "$project" --env-file /dev/null --file tests/compose.yaml)
if [[ "$suite" = api-e2e || "$suite" = load ]]; then
    compose+=(--profile api-e2e)
elif [[ "$suite" = coverage ]]; then
    compose+=(--profile coverage)
fi
trap '"${compose[@]}" down --volumes --rmi local --remove-orphans' EXIT

printf '\nPreparing %s tests in isolated Compose project %s\n' "$suite" "$project"

case "$suite" in
    integration|coverage)
        printf '  Services  PostgreSQL, Redis, ClickHouse\n'
        "${compose[@]}" up -d --wait --wait-timeout 60 postgres redis clickhouse
        if [[ "$suite" = coverage ]]; then
            mkdir -p target/coverage
            "${compose[@]}" run --rm --no-deps --volume "$PWD/target/coverage:/coverage" rust-coverage \
                sh -ec 'rustup component add llvm-tools-preview
                    cargo install cargo-llvm-cov --version 0.9.2 --locked
                    cargo fmt --all --check
                    cargo clippy --locked --all-targets -- -D warnings
                    cargo llvm-cov run --locked --bin pepeunit --no-report -- test-module
                    cargo llvm-cov run --locked --bin pepeunit --no-report -- test-integration --isolated-instance
                    set -- --ignore-filename-regex "(^|/)src/tests/"
                    cargo llvm-cov report "$@" --cobertura --output-path /coverage/cobertura.xml
                    cargo llvm-cov report "$@" --json --summary-only --output-path /coverage/summary.json
                    cargo llvm-cov report "$@"'
        else
            docker build -t "$project-integration" .
            "${compose[@]}" run --rm --no-deps integration \
                /app/bin/pepeunit test-integration --isolated-instance
        fi
        ;;
    api-e2e|load)
        docker build -t "$project-backend" .
        "${compose[@]}" up -d --wait --wait-timeout 60 postgres redis clickhouse emqx
        "${compose[@]}" run --rm --no-deps backend /app/bin/pepeunit migration-upgrade
        if [[ "$suite" = load ]]; then
            "${compose[@]}" exec -T postgres psql --username pepeunit --dbname pepeunit_test --set ON_ERROR_STOP=1 \
                --command "UPDATE instance_settings SET pu_ff_grafana_integration_enable = false, pu_mqtt_client_max_messages_rate = 'infinity', pu_mqtt_client_max_bytes_rate = 'infinity', pu_mqtt_max_client_connection_rate = '1000/s'"
        else
            "${compose[@]}" up -d --wait --wait-timeout 120 grafana peer-emqx peer-redis
            "${compose[@]}" exec -T postgres psql --username pepeunit --dbname pepeunit_test --set ON_ERROR_STOP=1 \
                --command 'CREATE DATABASE pepeunit_peer'
            "${compose[@]}" run --rm --no-deps peer /app/bin/pepeunit migration-upgrade
            "${compose[@]}" exec -T postgres psql --username pepeunit --dbname pepeunit_peer --set ON_ERROR_STOP=1 \
                --command 'UPDATE instance_settings SET pu_ff_grafana_integration_enable = false'
            "${compose[@]}" up -d --no-deps peer
        fi
        "${compose[@]}" up -d --no-deps backend nginx
        if ! "${compose[@]}" run --rm --no-deps backend /app/bin/pepeunit test-api-e2e --wait --bootstrap-owner; then
            "${compose[@]}" logs --tail 100 backend nginx emqx
            exit 1
        fi
        if [[ "$suite" = load ]]; then
            load_env=()
            for name in PU_TEST_LOAD_MQTT_{REPO_URL,DURATION,UNIT_COUNT,LINK_PAIRS,RPS,VALUE_TYPE,DUPLICATE_COUNT,MESSAGE_SIZE,POLICY_TYPE,WORKERS,MIN_STORED_RPS,BUFFER_QOS0}; do
                if [[ -v "$name" ]]; then
                    load_env+=(--env "$name")
                fi
            done
            "${compose[@]}" run --rm --no-deps backend /app/bin/pepeunit test-load-rest --users 40 --spawn-rate 10 --duration 15
            if ! "${compose[@]}" run --rm --no-deps --env PEPEUNIT_LOAD_ISOLATED_STORAGE=1 \
                "${load_env[@]}" backend /app/bin/pepeunit test-load-mqtt; then
                "${compose[@]}" logs --tail 100 backend nginx emqx
                exit 1
            fi
            exit
        fi
        api_args=(--wait --isolated-instance)
        if [[ "${2:-}" = isolated ]]; then
            api_args+=(--case bulk_firmware)
            shift
        fi
        api_args+=("${@:2}")
        if ! "${compose[@]}" run --rm --no-deps backend /app/bin/pepeunit test-api-e2e "${api_args[@]}"; then
            "${compose[@]}" logs --tail 150 backend nginx emqx grafana peer peer-emqx
            exit 1
        fi
        ;;
    *)
        printf 'Unknown test suite %s\n' "$suite" >&2
        exit 2
        ;;
esac
