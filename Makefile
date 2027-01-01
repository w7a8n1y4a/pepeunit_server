ifeq ($(origin CARGO),undefined)
CARGO := cargo
ifeq ($(shell command -v cargo 2>/dev/null),)
ifneq ($(wildcard $(HOME)/.cargo/bin/cargo),)
CARGO := "$(HOME)/.cargo/bin/cargo"
else ifneq ($(wildcard tmp/rust-tools/cargo/bin/cargo),)
RUST_TOOLS := $(CURDIR)/tmp/rust-tools
CARGO := env CARGO_HOME="$(RUST_TOOLS)/cargo" RUSTUP_HOME="$(RUST_TOOLS)/rustup" "$(RUST_TOOLS)/cargo/bin/cargo"
endif
endif
endif
CARGO_TARGET_DIR ?= target
LOCAL_RELEASE_INCREMENTAL ?= true
LOCAL_RELEASE_CODEGEN_UNITS ?= 256
DB ?= both
export CARGO_TARGET_DIR NAME DB

BINARY := bin/pepeunit
.DEFAULT_GOAL := help

.PHONY: help install update-deps build start stop clean federation-key migration-create migration-upgrade migration-rollback \
	fmt lint lint-rust test-module test-integration test-binary test-api-e2e test-load-rest test-load-mqtt

help:
	@printf '%s\n' \
		'install           Fetch locked Rust dependencies' \
		'update-deps       Update the Cargo lockfile' \
		'build             Build bin/pepeunit in release mode' \
		'federation-key    Create or check the instance key at PU_FEDERATION_KEY_FILE' \
		'start             Build and run the server on port 5000' \
		'stop              Stop the server started from this checkout' \
		'clean             Stop the local server and clean Cargo artifacts' \
		'migration-create    Create SQL files with NAME=lowercase_name' \
		'migration-upgrade   Apply pending migrations' \
		'migration-rollback  Roll back the latest migration' \
		'                    Optional migration target DB=postgres|clickhouse|both' \
		'fmt               Format the Rust source' \
		'lint              Check Rust formatting and run Clippy' \
		'lint-rust         Check Rust formatting and run Clippy' \
		'test-module       Run Rust unit tests' \
		'test-integration  Run Rust integration tests with isolated services' \
		'test-api-e2e      Run HTTP and MQTT E2E against the configured test instance' \
		'test-load-rest    Run REST load tests against the configured test instance' \
		'test-load-mqtt    Run MQTT load tests against the configured test instance'

install:
	$(CARGO) fetch --locked

update-deps:
	$(CARGO) update

build:
	$(CARGO) build --locked --release --bin pepeunit \
		--config "profile.release.package.pepeunit.incremental=$(LOCAL_RELEASE_INCREMENTAL)" \
		--config "profile.release.package.pepeunit.codegen-units=$(LOCAL_RELEASE_CODEGEN_UNITS)"
	install -D "$(CARGO_TARGET_DIR)/release/pepeunit" "$(BINARY)"
	strip --strip-debug "$(BINARY)"

federation-key: build
	$(BINARY) federation-key

start: build
	@$(MAKE) --no-print-directory stop
	@set --; if [ -f tmp/serve.args ]; then \
		while IFS= read -r arg; do set -- "$$@" "$$arg"; done < tmp/serve.args; \
	fi; exec $(BINARY) serve "$$@"

stop:
	@local_server_running() { \
		[ "$$(readlink "$$1/cwd" 2>/dev/null)" = "$(CURDIR)" ] || return 1; \
		case "$$(readlink "$$1/exe" 2>/dev/null)" in \
			"$(CURDIR)/$(BINARY)"|"$(CURDIR)/$(BINARY) (deleted)") return 0 ;; \
			*) return 1 ;; \
		esac; \
	}; \
	for proc in /proc/[0-9]*; do \
		local_server_running "$$proc" || continue; \
		pid=$${proc#/proc/}; \
		command=$$(tr '\0' '\n' 2>/dev/null < "$$proc/cmdline" | sed -n '2p'); \
		case "$$command" in serve|--port|--port=*|'') ;; *) continue ;; esac; \
		if ! kill -TERM "$$pid" 2>/dev/null; then \
			local_server_running "$$proc" || continue; \
			printf 'Cannot send SIGTERM to server PID %s\n' "$$pid" >&2; exit 1; \
		fi; \
		if local_server_running "$$proc"; then \
			kill -CONT "$$pid" 2>/dev/null || true; \
		fi; \
		for attempt in $$(seq 1 30); do \
			local_server_running "$$proc" || break; \
			sleep 1; \
		done; \
		if local_server_running "$$proc"; then \
			state=$$(sed -n 's/^State:[[:space:]]*//p' "$$proc/status" 2>/dev/null); \
			printf 'Waiting for server PID %s timed out (state %s)\n' "$$pid" "$${state:-unknown}" >&2; exit 1; \
		fi; \
	done

clean: stop
	$(CARGO) clean
	rm -f "$(BINARY)"

migration-create: build
	$(BINARY) migration-create "$$NAME" "$$DB"

migration-upgrade: build
	$(BINARY) migration-upgrade "$$DB"

migration-rollback: build
	$(BINARY) migration-rollback "$$DB"

fmt:
	$(CARGO) fmt --all

lint: lint-rust

lint-rust:
	$(CARGO) fmt --all --check
	$(CARGO) clippy --locked --all-targets -- -D warnings

test-module:
	$(CARGO) run --locked --bin pepeunit -- test-module

test-integration:
	bash tests/run-isolated.sh integration

test-binary:
	@printf '\nPreparing the release executable for API and load tests\n'
	@$(MAKE) --no-print-directory build

test-api-e2e: test-binary
	$(BINARY) test-api-e2e $(API_E2E_ARGS)

test-load-rest: test-binary
	$(BINARY) test-load-rest $(LOAD_REST_ARGS)

test-load-mqtt: test-binary
	$(BINARY) test-load-mqtt
