ALTER TABLE instance_resources_samples
    ADD COLUMN IF NOT EXISTS network_rx_bytes_per_second Float64,
    ADD COLUMN IF NOT EXISTS network_tx_bytes_per_second Float64,
    ADD COLUMN IF NOT EXISTS pu_instance_network_monthly_traffic_limit UInt64,
    ADD COLUMN IF NOT EXISTS pu_instance_network_traffic_reset_day UInt8,
    ADD COLUMN IF NOT EXISTS pg_used_bytes UInt64,
    ADD COLUMN IF NOT EXISTS cc_used_bytes UInt64,
    ADD COLUMN IF NOT EXISTS pu_instance_pg_size_limit UInt64,
    ADD COLUMN IF NOT EXISTS pu_instance_cc_size_limit UInt64,
    ADD COLUMN IF NOT EXISTS is_calibration UInt8;

ALTER TABLE unit_io_resources_aggregation
    ADD COLUMN IF NOT EXISTS user_uuid UUID,
    ADD COLUMN IF NOT EXISTS local_in UInt64,
    ADD COLUMN IF NOT EXISTS local_out UInt64,
    ADD COLUMN IF NOT EXISTS external_in UInt64,
    ADD COLUMN IF NOT EXISTS external_out UInt64;

DROP TABLE IF EXISTS unit_io_resources_aggregation_rebuild SYNC;
CREATE TABLE unit_io_resources_aggregation_rebuild
(
    start_window_datetime DateTime('UTC'),
    end_window_datetime DateTime('UTC') MATERIALIZED start_window_datetime + INTERVAL 1 HOUR,
    unit_io_uuid UUID,
    total_requests UInt64,
    total_bytes UInt64,
    total_datapipe_bytes_increment UInt64,
    user_uuid UUID,
    local_in UInt64,
    local_out UInt64,
    external_in UInt64,
    external_out UInt64,
    CONSTRAINT start_on_hour CHECK start_window_datetime = toStartOfHour(start_window_datetime)
)
ENGINE = SummingMergeTree((total_requests, total_bytes, total_datapipe_bytes_increment, local_in, local_out, external_in, external_out))
PARTITION BY toYYYYMM(start_window_datetime)
ORDER BY (unit_io_uuid, user_uuid, start_window_datetime)
TTL end_window_datetime + INTERVAL 90 DAY
SETTINGS non_replicated_deduplication_window = 1000;

INSERT INTO unit_io_resources_aggregation_rebuild (start_window_datetime, unit_io_uuid, total_requests, total_bytes, total_datapipe_bytes_increment, user_uuid, local_in, local_out, external_in, external_out)
SELECT start_window_datetime, unit_io_uuid, total_requests, total_bytes, total_datapipe_bytes_increment, user_uuid, local_in, local_out, external_in, external_out FROM unit_io_resources_aggregation;
EXCHANGE TABLES unit_io_resources_aggregation AND unit_io_resources_aggregation_rebuild;
DROP TABLE IF EXISTS unit_io_resources_aggregation_rebuild SYNC;

CREATE TABLE IF NOT EXISTS unit_io_storage_hours
(
    start_window_datetime DateTime('UTC'),
    unit_io_uuid UUID,
    user_uuid UUID,
    stored_bytes UInt64,
    CONSTRAINT start_on_hour CHECK start_window_datetime = toStartOfHour(start_window_datetime)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(start_window_datetime)
ORDER BY (start_window_datetime, unit_io_uuid, user_uuid)
TTL start_window_datetime + INTERVAL 90 DAY;
