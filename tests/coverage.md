# Regression coverage

The comparison uses tag `1.5.0`. Its 55 unit test functions and 216 service test functions include several checks that now run in one Rust scenario. The table tracks observable guarantees and remaining gaps. The worker manager tests for Gunicorn belong to the Python deployment.

| Tests in `1.5.0` | Guarantee | Rust check | Remaining gap |
| --- | --- | --- | --- |
| `app/configs/test_error_codes.py` | Error numbers stay stable and unique | `instance_portrait_openapi_and_error_catalog` | Log formatting and catalog usage checks |
| `app/services/auth/test_auth_service.py` | Session claims distinguish agents, instances, current account status and token expiration | `signed_sessions_use_the_current_account_and_expiration`, `accounts_keys_challenges_and_pagination`, `owner_controls_admin_role` | Further token decoding branches |
| `app/services/auth/test_authorization_service.py`, `05_permission_test.py` | Agent type, role, ownership and visibility govern access, including inherited and explicit grants | `user_role_requirements_distinguish_all_agents_and_roles`, `owner_and_admin_roles_do_not_confer_resource_ownership`, `unit_and_io_visibility_respect_ownership_and_scoped_grants`, `unit_and_io_permissions` | Additional protected grant deletion paths |
| `05_permission_test.py` | Visibility and grants filter rows before count and pagination | `unit_visibility_and_explicit_grants_filter_the_count_before_pagination`, `unit_io_filters_grants_and_linked_inputs_before_paginating` | Additional permission query filters |
| `app/services/auth/test_challenge.py`, `01_user_test.py` | A failed signature leaves the challenge usable, and successful sign-in consumes it once | `accounts_keys_challenges_and_pagination`, `auth_challenges_grafana_tickets_and_telegram_codes_are_consumed_once`, `login_token_binds_the_challenge_to_its_instance_and_expiration` | The full set of malformed key forms |
| `01_user_test.py`, `10_instance_settings_test.py` | Bootstrap and role changes preserve one Owner and enforce account quotas | `owner_controls_admin_role`, `registration_quota_serializes_writes_and_owner_assignment_is_atomic` | CLI argument and settings update cases |
| `02_repo_test.py` | Public history, tag filtering, cache cleanup and persisted sync outcomes | `real_git_repositories_commits_and_pagination`, `selects_head_tags_and_full_pins_from_the_requested_remote_branch`, `evicts_cached_repository_without_leaving_lock_files`, `repository_sync_failure_persists_the_error_and_terminal_notice` | Bulk repository updates and remaining duplicate and in-progress synchronization cases |
| `02_repo_test.py` | Private hosts authenticate and isolate credentials | `private_repository_credentials` | A successful run requires credentials for the real fixtures |
| `03_unit_test.py` | Unit state, firmware archives, environment, commands, logs and bulk updates work over public protocols | `unit_lifecycle_and_firmware_archives`, `firmware_installed_by_pepeunit_client`, `firmware_revision_commits_the_environment_and_topics_before_publishing`, `firmware_environment_size_accounts_for_nested_escaping_and_optional_values`, `mqtt_device_workflow`, `bulk_firmware`, `compiled_firmware_release_and_mqtt_command` | Further cases around compiled firmware and retries |
| `04_unit_io_test.py` | The configured policies write samples and expose paginated history, CSV and deletion | `mqtt_to_data_pipe_storage`, `mqtt_last_value_updates_unit_io`, `data_pipe_csv_and_config_validation`, `invalid_data_pipe_config_and_csv_keep_the_previous_configuration_and_history`, `history_aggregation_validates_window_boundaries_and_keeps_the_last_accepted_window`, `history_time_window_keeps_its_expiration_boundary_and_applies_filters` | Further retention and limits at the API boundary |
| `03_unit_test.py`, `04_unit_io_test.py` | Connections deliver data to the intended input and enforce connection limits | `typed_links_and_mqtt_routing`, `mqtt_link_chain_stops_after_unlink`, `concurrent_links_share_the_last_input_or_output_slot_atomically`, `mqtt_processing_preserves_payload_qos_and_the_selected_recipient` | Additional topology and permission transitions |
| `06_metrics_test.py` | Instance counters and public aggregation can be inspected | `instance_portrait_openapi_and_error_catalog`, `unit_visibility_and_explicit_grants_filter_the_count_before_pagination`, `stores_instance_resources_and_reads_network_traffic`, `prometheus_dashboard_metrics` | Public UnitIO and link counters with mixed visibility |
| `07_grafana_test.py` | The user's organization, ticket, dashboard, panel limits, publication and data access work | `grafana_ticket_lifecycle`, `dashboards_apply_creator_uniqueness_and_the_persisted_panel_limit`, `grafana_dashboard_publication_and_datasource` | Browser OAuth exchange and additional dashboard list and deletion cases |
| `08_icon_test.py`, `09_unit_group_test.py` | Instance and group icons are readable and membership obeys ownership | `instance_portrait_openapi_and_error_catalog`, `unit_group_membership_and_icon` | Icon replacement, lifecycle cleanup and several group list and quota cases |
| `11_peer_test.py` | Peer discovery observes public state and persists inaccessible-peer failures | `federation_pages_and_peer_scan`, `federation_exchanges_state_with_a_second_instance` | Oversize responses, trust changes and cross-instance repository propagation |
| `12_operation_task_test.py`, `13_notification_test.py` | Tasks produce persisted outcomes and send only the recipient's notifications | `repository_sync_failure_persists_the_error_and_terminal_notice`, `pending_notifications_skip_locked_rows_and_keep_terminal_reports`, `repository_notifications_stream_and_read_status`, `owner_launches_rust_suite` | Additional terminal notification types and failure reports through the public launcher |
| `13_notification_test.py` | Threshold events reach their recipient and scheduled reports select the correct user | `mqtt_data_pipe_alert_reaches_its_recipient`, `scheduled_reports_are_delivered_once_per_recipient_and_slot` | More examples of rendered text and a dedicated delivery rate-limit test |
| `01_user_test.py`, `13_notification_test.py` | Chat binding is one-time and Telegram receives updates through the selected mode | `auth_challenges_grafana_tickets_and_telegram_codes_are_consumed_once`, `telegram_transport`, `telegram_webhook_authentication` | Live delivery to Telegram requires a configured bot and recipient |

## Rust runtime guarantees

| Guarantee | Check |
| --- | --- |
| PostgreSQL and ClickHouse move forward and back and recover interrupted ClickHouse migrations | `postgres_migrations_initialize_roll_back_and_recreate_the_schema`, `initializes_rolls_back_and_restores_clickhouse_schema` |
| The writer retains samples in channel order after a temporary failure and drains the accepted writes at channel close | `retries_the_same_batch_and_drains_accepted_samples_in_order_on_close` |
| A ClickHouse batch survives failure and a lost acknowledgement with one stored copy. Importing the same CSV after deletion restores its rows. | `recovers_a_data_pipe_batch_after_storage_failure_and_a_lost_acknowledgement` |
| Typed MQTT delivery and storage keep up during the full publish window | The isolated `load` suite checks client writes, processor ingress, committed samples and delivery counts and compares typed p95 with the direct broker route using a 20 ms budget. |

## Running and reviewing tests

`make test-module` runs the in-memory checks in `pepeunit`. `make test-integration` runs `pepeunit test-integration --isolated-instance` with disposable services. `bash tests/run-isolated.sh api-e2e --check-launcher` starts the two instances, Grafana and their dependencies with deployment image versions. It uses the real Git fixtures. On `master`, CI runs API E2E in the container started by deploy. On a protected ref, the CI job requires each private repository or compiled release scenario with a configured JSON fixture to execute.

The instance Owner launches API E2E through `POST /instances/integration_tests`. The suite reports failed cases and skip reasons. It continues checking independent scenarios after a failure when cleanup succeeds. Instance-wide scenarios require the disposable profile. The firmware scenario runs the Rust device client in the `pepeunit` executable.

`make test-coverage` runs the unit and integration suites using one instrumented `pepeunit` binary. It reports the application code they execute and writes `target/coverage/cobertura.xml` and `target/coverage/summary.json`. Use the individual `entities`, `use_cases`, `interface_adapters` and `frameworks` files to choose additional checks. Report the full API E2E outcomes alongside the line coverage report.

Run `bash tests/run-isolated.sh load` to test the default 120-second window with 100 Units at 200 publications/s each. Link probes run during that same window and use a separate direct route. The runner reads the `PU_TEST_LOAD_MQTT_*` overrides exported for the test. The result distinguishes the publishing, drain, verification and cleanup phases.

## Line coverage measurements

The first measurement on 2026-12-01 ran 25 unit and 18 integration tests. The expanded suites passed 35 unit and 22 integration tests. Both measurements use the same Rust line counts.

| Source layer | First coverage | Current coverage | Covered lines | Instrumented lines |
| --- | ---: | ---: | ---: | ---: |
| Entities | 34.88% | 64.62% | 2,486 | 3,847 |
| Use cases | 17.60% | 45.05% | 2,442 | 5,421 |
| Interface adapters | 24.27% | 31.18% | 5,596 | 17,950 |
| Frameworks | 6.29% | 6.29% | 187 | 2,975 |
| Entry point | 100.00% | 100.00% | 3 | 3 |
| Total | 22.66% | 35.48% | 10,714 | 30,196 |

The full disposable API E2E run passed 24 cases, including the Owner launcher and its report. Three cases were skipped because the private repository, compiled firmware release and Telegram fixtures were unavailable. The firmware client, LastValue and link-chain scenarios also passed on a second disposable instance. With DataPipe disabled, the Owner report recorded the reason for skipping LastValue. Marking that case as required in the CLI produced a failure and the later cases still ran.

## MQTT load measurement

On 2026-12-01, the isolated 120-second TimeWindow run used 100 clients and four typed links. The processor received all 2,400,000 load messages and DataPipe retained all 2,400,000 samples in ClickHouse. Each routing path delivered 96,000 probes. Direct p95 was 1.00 ms and typed p95 was 3.25 ms. EMQX reported zero dropped deliveries.
