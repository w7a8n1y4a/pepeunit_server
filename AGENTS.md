# Pepeunit backend development rules

## Architecture

- Organize `app/` into four layers, grouped by business area or external
  system. Dependencies point inward.
- Put DDD entities, value objects, and their invariants in `app/entities/`.
  Keep this layer independent of application and infrastructure code.
- Put scenarios, their inputs and outputs, and their ports in
  `app/use_cases/`. Give each operation a class with an `execute` method.
- Put protocol translation, presentation, and storage mappings in
  `app/interface_adapters/`. Keep database rows separate from entities.
- Put process startup, driver connections, and dependency assembly in
  `app/frameworks/`. Assemble adapter and use case dependencies there.

## Python code

- Define application functions only as public methods of the class that owns
  the data or operation. Do not add module-level or nested functions, including
  `async def`. This applies to parsing, validation, and error handling too.
- Private functions, methods, and classes are forbidden. This includes names
  such as `_func`, `__func`, `_Class`, and `__Class`. Use the standard names for
  Python protocol methods such as `__init__`.
- Global variables are forbidden. Keep dependencies and working state on an
  instance or pass them as arguments. This includes module-level parsers and
  hidden module state such as `@cache` or `@lru_cache` on a free function.
- Each method and class must have its own responsibility. Do not add aliases
  for existing calls, classes that only group helpers, or closure factories that
  bind one argument. Keep simple checks next to their data. Express a repeated
  rule in one named method with explicit arguments.
- Keep the main operation readable from top to bottom. Use early returns and
  keep error handling next to the operation that can fail. Avoid nested
  exception handlers and comprehensions that also build errors.
- Comments are forbidden in code and schema files, including YAML.
- Write identifiers and error messages in English. Use `snake_case` for
  modules, methods, and fields, `PascalCase` for classes, and
  `UPPER_SNAKE_CASE` for constants.
- Hardcoded domain and protocol keys, enum-like values, statuses, commands,
  and meaningful numeric limits are forbidden in application logic. Reuse
  enums in the owning layer and business area.
  Prefer typed model attributes over string dictionary keys. Define wire
  literals once in enums or typed schema declarations and reuse those types.
  Keep contract defaults in the selected versioned dictionary, not in code.
  Review size is not an exception to this rule.
- REST route declarations are an exception: write paths in route decorators
  and prefixes and tags in
  `app/interface_adapters/inbound/http/v1/endpoints.py`. Do not introduce
  route enums.
- Fixed technical limits are named `UPPER_SNAKE_CASE` constants on the class
  that owns the operation, as in `IconImage.MAX_BYTES`. They are not enums.
  Use `settings` or `runtime.get()` for limits intended to change at runtime.
- FastAPI route declarations and HTTP dependency functions are exceptions to
  the class-only function and module-state rules. Bind cases with
  `Depends(HttpUseCase(...))` and assemble their dependencies in
  `app/frameworks/composition/`.
- Annotate parameters and return values. Use `list[T]`, `dict[K, V]`, and
  `T | None`. Type entity UUIDs as `uuid_pkg.UUID` with `import uuid as uuid_pkg`.
  Use `datetime.now(UTC)` for the current time.
- Order imports by standard library, third-party packages, then absolute
  imports from `app`. Follow the Python 3.14 Ruff configuration in
  `pyproject.toml`. Use four spaces, double quotes, and a target width of 79.

## Use cases and repositories

- Write each operation as a vertical slice. Follow the sequence in
  `CreateUnit.execute()`. A reader should be able to
  trace the checks, decisions, data changes and result from top to bottom.
  Keep the steps at the same level of detail and include only the steps the
  operation needs. Make the order of side effects visible at the call site.
- Let the use case decide when to fetch data or perform an external action.
  Keep queries, file and network access, decoding and transport errors in the
  repository or client that owns them. Keep rules that compare domain values
  with the data they validate. Extract a method when it names a distinct
  responsibility or a shared rule.

- Before adding a method, search for an existing implementation. Read its
  definition and its callers. Check the arguments, return type, and which
  layer calls it. Reuse a matching method directly.
- Before introducing a mechanism, trace the closest existing use case from
  its controller through dependencies, domain rules, and outbound ports.
  Matching a name or one method is not enough. Identify what can be reused
  before editing. If a rule repeats, extend one shared implementation and
  switch its consumers in the same review; do not add a local variant or
  merely hide the duplicate in a new method.
- For byte-limited uploads, follow `icon_router.upload_icon`: the HTTP
  boundary reads at most the byte limit plus one. The use case validates size
  before parsing or storing. This is the HTTP transport exception to the
  rule that file access belongs in repositories. Reading must not reject
  content or assemble validation errors.
  Use `is_valid_content_size` in
  `app/use_cases/shared/validation/content_size.py`. Pass bytes for byte
  limits and text for character limits.
- Stateless shared validators retain the module-level pattern in the
  respective layer's validation modules.
- For file formats, put shared decoding, structural validation, and format
  errors under `app/interface_adapters/outbound/documents/`. A concrete repository
  selects the model and reads the resources specific to that document.
  `BaseYamlRepository` and `UnitManifestRepository` implement this for YAML.
- Keep schema resource filenames in the manifest contract enums. Store versioned
  dictionaries in
  `app/interface_adapters/outbound/documents/unit_manifest/<contract_version>/dictionary.yml`.
  The manifest contract covers the unit definition, the platform dictionary
  and the rules for applying them together. Both YAML documents declare the
  same top-level `contract_version` string, which also names the directory.
  Use `v<major>` or `v<major>.<minor>` (for example `v1`, `v1.2`, or `v3`).
  Decode the unit YAML once and check its header against
  `ManifestContractVersion` before loading that exact contract's dictionary.
- `GitRepoRepository` selects a file at the requested commit and returns its
  bytes. `ParseRepositoryManifest` passes the bytes to its format repository and
  applies manifest rules such as checking search fields against the dictionary.
  Service methods that only forward a repository call are forbidden.
- Route REST, MQTT, Telegram, and background operations through the same use
  cases. Compare a new case's inputs, ports, and validation with the closest
  existing case. For firmware changes, see `ChangeFirmware`.
- Check agent permissions, ownership, and visibility through
  `self.identity.authorization` in the use case.
- Put SQL queries in the outbound PostgreSQL adapters. Use `BaseRepository`
  with the session supplied by the composition layer. Open a new scope with
  `ApplicationComposition.open()` for background work.
- For pagination use a filter based on `BasePaginationRestMixin` and the
  existing PostgreSQL query helpers. Return the filtered row count before
  applying `offset` and `limit`.

## API and validation

- Pydantic data models must not declare `model_config` or use `ConfigDict`,
  including `model_config = ConfigDict(...)`. Configure strict document
  parsing where the format repository calls `model_validate`.
- Define request bodies and JSON responses in
  `app/interface_adapters/inbound/http/schemas/`. Follow `UnitGroupCreate`,
  `UnitGroupUpdate`, and `UnitGroupRead`. Set `response_model` on REST handlers
  and use `def` for synchronous CRUD.
- Raise user-facing errors from `app/use_cases/shared/errors.py` with an explicit code,
  such as `raise RepoError(msg, code=ErrorCode.REPO_SYNC_FAILED)`. The client
  translates errors by number. Check both catalogs before allocating a number
  in the entity's range. [Python error codes](app/entities/shared/error_codes.py)
  and [Go error codes](message_processor/internal/apperr/codes.go).
- Use the scoped enums with the shared validators. Pass
  `NotFoundEntity` to `is_valid_object`, `UuidEntity` to `is_valid_uuid`,
  and `JsonPayload` to `is_valid_json`.

## Storage and DataPipe

- Define PostgreSQL tables in `app/interface_adapters/outbound/postgres/rows/`
  as `SQLModel` with `table=True`.
  Register each new model module in `MODEL_MODULES` in `alembic/env.py`.
  Provide `upgrade()` and `downgrade()` in `alembic/versions/` for schema
  changes. For ClickHouse, add the next numbered SQL file in
  `clickhouse/migrations/`.
- Read environment variables and runtime settings in
  `app/frameworks/settings/`. Pass configurable values or an
  `InstanceConfiguration` port to the other layers. Update `.env_example`
  when adding an environment variable.
- Put DataPipe message handling in `message_processor/internal/datapipe/` and storage
  queries in `message_processor/internal/database/`. Pass `context.Context` to
  storage calls and background loops.
- Keep DataPipe configuration field names and enum values in sync between the
  YAML adapter and `message_processor/internal/types/datapipe.go`.
  API E2E examples are in `tests/api_e2e/data/datapipe/`.

## Tests

- Put unit tests in `tests/unit/` and run them with `make test-module`.
  Cover entity invariants and individual use case decisions with inputs in
  memory and fakes for ports. Parametrize boundary values and decision
  matrices here. Unit tests run in pre-commit and CI.
- Put integration tests in `tests/integration/` and run them with
  `make test-integration`. Enter through the use case's `execute()` for
  application scenarios. Connect the real adapters that determine the
  result. Check persisted state, SQL filters before pagination, transaction
  boundaries, and adapter contracts. Keep Go storage integration tests near
  the DataPipe code and run them with the same command. Use isolated test
  services. CI runs the integration suite.
- Put API E2E scenarios in `tests/api_e2e/` and keep them independent of
  `app`. Exercise public HTTP and MQTT contracts with
  `make test-api-e2e` against a running instance. PostgreSQL may be used for
  fixture setup and restoration. Mark feature-dependent tests in
  `tests/api_e2e/pytest.ini`. Use the `isolated` marker for scenarios that
  affect resources across the instance and run them on the disposable
  instance. CI runs API E2E, and the instance Owner can launch the suite
  against the configured instance. Unit and integration tests run from the
  repository.
- Assert each guarantee at the lowest level that can reproduce the
  regression. A use case can appear in all three suites with a different
  assertion in each. When migrating historical tests, map each current
  guarantee to an assertion and preserve uncovered behavior.

## Checks

- `make lint` applies Ruff fixes. Format changed Python files with
  `uv run ruff format <files>` and Go files with `gofmt -w <files>`.
  Check the DataPipe build with `make build-data-pipe`.
- Limit backend support for tests to Owner-triggered API E2E launch and
  cleanup.
