# Pepeunit backend development rules

Do not add new blocks to `README.md`.

## Architecture

- Group the four layers in `src/` by business area or external system.
  Dependencies point inward.
- Put domain entities, value objects, and invariants in `src/entities/`.
- Put application operations, inputs, outputs, and ports in `src/use_cases/`.
  Give each operation its own type with an `execute` method.
- Put protocol translation, presentation, and I/O for application operations
  in `src/interface_adapters/`. Adapters create and own driver clients and
  pools and translate transport errors. Keep queries and storage mappings in
  outbound adapters and database rows separate from entities.
- Put configuration, process startup and shutdown, scheduling, and dependency
  assembly in `src/frameworks/`.
- Wire the HTTP and gRPC services in `src/frameworks/http.rs` and the REST
  modules in `src/frameworks/http/routes.rs`. Keep mutable runtime state
  separate from published data. `PublishInstance` prepares the snapshot and
  `src/interface_adapters/publication.rs` prepares reusable response bytes.

## Rust code

- Build one `pepeunit` executable. Run HTTP, MQTT, DataPipe, and periodic work
  on the multithreaded Tokio runtime. Make background loops cancellable.
- Use async ports for I/O. Bound queues, preserve event order per UnitIO
  across workers, and drain accepted writes during shutdown. Use synchronous
  mutexes and read-write locks for brief in-memory access. Drop their guards
  before I/O or `.await`.
- Use typed request, response, and storage structs. Declare protocol values
  in their owning enums or schemas and fixed limits as associated constants.
- Use English identifiers and error messages and follow Rust naming
  conventions. Keep code and schema files free of comments.

## Use cases and repositories

- Write vertical slices following `CreateUnit::execute`. Keep checks,
  decisions, effects, and the result visible. Use cases decide when to read
  data through ports, apply scenario rules, and perform external actions.
- Trace the closest operation through its controller, ports, and adapters
  before adding a method. Reuse the port and adapter for the same data.
  Extend shared rules in place and update their consumers together.
- Route application operations from REST, gRPC, MQTT, Telegram and background jobs
  through use cases, including reads. Apply existing checks for permissions,
  ownership, and visibility there. Adapters may serve protocol metadata and
  snapshots prepared by a use case. See `ChangeFirmware` for firmware changes.
- Use typed filters and shared pagination helpers. Return the filtered
  count before offset and limit.

## Documents and uploads

- For byte-limited uploads, buffer the limit plus one byte in the shared HTTP
  upload adapter. Use cases check size before decoding or storing uploads and
  individually selected manifests. Apply character limits to decoded text.
- Let use cases select a tag from repository versions. Fetch branches, tags,
  manifests and release assets through Git hosting APIs. Use the same byte
  limit for uploaded and tagged `unit.yml`. Bound bulk reads.
- Decode documents and translate format errors in
  `src/interface_adapters/outbound/documents/`. Decode each `unit.yml` once,
  check its structure and `contract_version`, and call the shared domain
  validator, including `search` rules. Load the matching dictionary and field
  defaults from `src/interface_adapters/outbound/documents/unit_manifest/<contract_version>/dictionary.yml`.
  Use version names `v<major>` or `v<major>.<minor>`.

## API and validation

- Group routes, request bodies, and responses by business area in inbound HTTP
  adapters. Decode and validate request shape there, and preserve the public
  HTTP and MQTT contracts, including protocol error responses.
- Use cases reject operations with `ApplicationError::Fault` and an explicit
  `ErrorCode`. HTTP adapters translate faults to public responses. Keep error
  numbers stable and check the [catalog](src/entities/shared/error_code.rs)
  before allocating a number in the entity's range.
- Keep user-facing responses and notifications in Russian and English using
  the account language and the dictionaries in `src/entities/language/`.
  Preserve machine-readable codes and keys. Use English by default. Keep
  credentials, key material and raw upstream errors out of public details.
- Document REST in `src/interface_adapters/inbound/http/openapi-v1.json`.
  Swagger UI at `/docs` reads `/api/v1/openapi.json`. The API root has no
  version handler. ReDoc and the OAuth redirect page have been removed.
- Resolve the active account and check the role before serving protected
  responses, including cache hits. In 1.7, `GET /instance`, `/error-codes`,
  `/icons` and `/icons/{uuid}` require a User, Admin or Owner JWT in
  `x-auth-token`. Keep private reads uncached by shared HTTP intermediaries.
- Share the internal icon cache between single and batch reads. Count the
  1–50 repeated `uuids` parameters before deduplication, fetch all misses
  in one PostgreSQL query and omit missing icons. Single reads return PNG.
  The batch response maps UUIDs to Base64 PNGs under `icons`.
- Enforce account roles, device identity and ownership at each operation.
  In 1.7 other users see Unit and UnitIO summaries. Keep sensitive data
  and creator actions restricted. The former `/permissions` API is gone.

## Federation

- Users call REST on their selected instance. The three POST operations
  `search-users`, `search-units` and `list-unit-io` live under
  `/api/v1/federation/{uuid}/`. Keep their `/peers/{uuid}/` compatibility
  aliases on the same handlers with identical authentication and validation.
- The server-to-server contract lives in
  `src/interface_adapters/federation/federation.proto`. Use the gRPC service
  `pepeunit.federation.v1.Federation` over HTTP/2. An instance with a public
  address calls `OpenGlobalInstance`. One without an address uses
  `OpenLocalInstance` and signs the returned challenge in a second call.
- `Exchange` is the bidirectional stream between trusted peers. Keep the
  signed, short-lived, single-use Exchange JWT separate from account tokens.
  Preserve signature checks, peer trust, request bounds and cancellation.
  Provision the persistent instance key explicitly with `make federation-key`.

## Storage and DataPipe

- Generate both directions with `make migration-create NAME=lowercase_name`.
  Use `DB=postgres` or `DB=clickhouse` for one store. Keep UTC IDs in the form
  `YYYY_MM_DD_HH_MM_name` and preserve published IDs. Keep ClickHouse scripts
  safe to rerun. Paths are `migrations/postgresql/` and `migrations/clickhouse/`.
- Read environment variables in `src/frameworks/settings.rs` and pass values
  or a settings port. Give each variable in `.env_example` a non-empty
  example and add new variables there.
- Put DataPipe rules in `src/entities/` and scenarios in `src/use_cases/telemetry/`.
  Match YAML fields and enum values to `src/entities/telemetry/data_pipe.rs`.
  Examples are in `src/tests/api_e2e/data/datapipe/`.

## Tests

- In `src/tests/unit/`, cover entity invariants and use case decisions with
  in-memory inputs and fakes for ports.
- In `src/tests/integration/`, enter scenarios through `execute` and connect
  the real adapters to isolated services. Check persisted state, SQL filters
  before pagination, transaction boundaries, and adapter contracts.
- In `src/tests/api_e2e/`, exercise public HTTP and MQTT with real firmware
  repositories. Use PostgreSQL for fixture setup and restoration as needed. Gate
  instance-wide cases on `--isolated-instance` and run them on a disposable
  instance. Support launch by the instance Owner and scope backend operations
  to the run and its cleanup.
- Place scenarios in the corresponding subject module in `src/tests/api_e2e/`.
  Keep dispatch and shared run state in `mod.rs`. Check authenticated REST
  behavior in `instance.rs` and `peers.rs`, and gRPC in `federation.rs`.
- Before running any API E2E scenarios, clear test data from previous runs
  through the Owner cleanup operation, even when
  `PU_TEST_API_E2E_CLEAR_DATA_AFTER_RUN` is false. Require cleanup to succeed
  before starting scenarios. The flag controls retention of the current
  run's fixtures. Always clean up temporary peers and identify test fixtures
  so the next run can recover data left by an interrupted run.
- Test each guarantee at the lowest level that reproduces the regression.
  Preserve the asserted behavior when migrating tests.

## Checks

- For changes to Rust code, run `make fmt`, `make lint`, `make test-module`, and
  `make build`.
- Run `make test-integration` for changes to storage, transactions, or
  behavior that depends on a real adapter.
- For changes to public behavior or protocol handling, run relevant E2E
  cases with `bash tests/run-isolated.sh api-e2e` for a disposable instance or
  `make test-api-e2e` for a configured test instance.
- Run load tests for performance, capacity, or resource-usage changes or on
  request. Use `bash tests/run-isolated.sh load` for a disposable instance, or
  `make test-load-rest` and `make test-load-mqtt` for a configured test instance.
