# Pepeunit backend development rules

Do not add new blocks to `README.md`.

## Architecture

- Organize `src/` into four layers grouped by business area or external
  system. Dependencies point inward.
- Put DDD entities, value objects, and their invariants in `src/entities/`.
  Keep this layer independent of application and infrastructure code.
- Put operations, inputs, outputs, and ports in `src/use_cases/`. Give each
  operation its own type with an `execute` method.
- Put protocol translation, presentation, and storage mappings in
  `src/interface_adapters/`. Keep database rows separate from entities.
- Put process startup, driver connections, and dependency assembly in
  `src/frameworks/`. Assemble adapters and use cases there.

## Rust code

- Build the server as the single `pepeunit` executable. Run HTTP, MQTT,
  DataPipe, and periodic work on the multithreaded Tokio runtime.
- Use async ports for I/O. Preserve event order per UnitIO across workers,
  bound queues, and drain accepted writes during shutdown. Hold synchronous
  locks only for in-memory updates.
- Use typed request, response, and storage structs. Declare protocol values
  in their owning enums or schemas. Keep defaults for versioned contracts in
  their dictionaries. Use associated constants for fixed technical limits.
- Write identifiers and error messages in English. Use Rust naming and
  formatting conventions. Keep code and schema files free of comments.

## Use cases and repositories

- Write use cases as vertical slices. Follow `CreateUnit::execute` and keep
  the sequence of checks, decisions, effects, and the result visible.
- Let a use case decide when to fetch data and perform external actions.
  Keep queries, network and file access, decoding, and transport errors in
  the owning adapters. Keep rules that compare domain values with the data
  they validate.
- Trace the closest operation from its controller through its ports and
  adapters before adding a method. Extend shared rules in place and update
  their consumers together. Reuse the owning adapter directly when the
  operation only needs to retrieve data.
- For byte-limited uploads, follow the icon HTTP adapter. Read the byte limit
  plus one at the boundary. Validate size in the use case before parsing or
  storing. For character limits, validate the decoded text.
- Keep shared document decoding and format errors in
  `src/interface_adapters/outbound/documents/`. The concrete adapter selects
  the model. Load the dictionary from
  `src/interface_adapters/outbound/documents/unit_manifest/<contract_version>/dictionary.yml`.
  Decode the unit YAML once, validate its `contract_version`, and use the
  dictionary with the same version. Keep version names in the form `v<major>`
  or `v<major>.<minor>`.
- Let the Git adapter return bytes from the requested commit. Apply manifest
  rules such as validation of search fields in the use case.
- Route REST, MQTT, Telegram, and background operations through shared use
  cases. Apply agent permissions, ownership, and visibility through the
  existing authorization checks. For firmware changes, see `ChangeFirmware`.
- Use typed filters and shared pagination helpers. Return the filtered row
  count before applying offset and limit.

## API and validation

- Declare routes, request bodies, and response types in the inbound HTTP
  adapters grouped by business area. Keep the public HTTP and MQTT contracts
  stable.
- Return `ApplicationError` with an explicit `ErrorCode` for user-facing
  failures. The client translates errors by number. Check the catalog before
  allocating a number in the entity's range. [Rust error codes](src/entities/shared/error_code.rs).

## Storage and DataPipe

- Keep queries and storage mappings in the outbound adapters. Generate both
  directions with `make migration-create NAME=lowercase_name`. Use
  `DB=postgres` or `DB=clickhouse` for changes to one store. Keep the timestamp
  in UTC with the form `YYYY_MM_DD_HH_MM_name`. Keep published migration IDs
  stable and make the ClickHouse scripts safe to rerun. Migration paths are
  `migrations/postgresql/` and `migrations/clickhouse/`.
- Read environment variables in `src/frameworks/settings.rs`. Pass configured
  values or the appropriate settings port to other layers. Add each new
  variable to `.env_example`. Every variable in `.env_example` must have a
  non-empty example value.
- Keep the minimum set of variables required for deployment in `.env.global`
  and `.env.local` in the `pepeunit_deploy` repository.
- Keep DataPipe rules in `src/entities/` and scenarios in
  `src/use_cases/telemetry/`. Make background loops cancellable. Keep YAML
  configuration fields and enum values in sync with
  `src/entities/telemetry/data_pipe.rs`. Examples are in
  `src/tests/api_e2e/data/datapipe/`.

## Tests

- Put Rust unit tests in `src/tests/unit/` and run them with `make test-module`.
  Cover entity invariants and individual use case decisions with inputs in
  memory and fakes for ports. Unit tests run in pre-commit and CI.
- Put Rust integration tests in `src/tests/integration/` and run them with
  `make test-integration`. Enter application scenarios through `execute`.
  Connect the real adapters that determine the outcome. Check persisted
  state, SQL filters before pagination, transaction boundaries, and adapter
  contracts against isolated test services.
- Put API E2E scenarios in `src/tests/api_e2e/`. Exercise public HTTP and MQTT
  behavior against a running instance with `make test-api-e2e`. Use the real
  firmware repositories. PostgreSQL may be used for fixture setup and
  restoration. Gate scenarios that affect resources across the instance on
  `--isolated-instance` and run them on a disposable instance. The instance Owner can launch the
  suite. Keep all backend test operations scoped to this launch and cleanup.
- Assert each guarantee at the lowest level that can reproduce the
  regression. When migrating tests, preserve the behavior they assert.

## Checks

- Build with `make build`, format with `make fmt`, and check with `make lint`.
  Run the public REST and MQTT load tools with `make test-load-rest` and
  `make test-load-mqtt`.
