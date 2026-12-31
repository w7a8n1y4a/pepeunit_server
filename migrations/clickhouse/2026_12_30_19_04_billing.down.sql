ALTER TABLE instance_resources_samples
    DROP COLUMN IF EXISTS network_rx_bytes_per_second,
    DROP COLUMN IF EXISTS network_tx_bytes_per_second,
    DROP COLUMN IF EXISTS pu_instance_network_monthly_traffic_limit,
    DROP COLUMN IF EXISTS pu_instance_network_traffic_reset_day,
    DROP COLUMN IF EXISTS pg_used_bytes,
    DROP COLUMN IF EXISTS cc_used_bytes,
    DROP COLUMN IF EXISTS pu_instance_pg_size_limit,
    DROP COLUMN IF EXISTS pu_instance_cc_size_limit,
    DROP COLUMN IF EXISTS is_calibration;

DROP TABLE IF EXISTS unit_io_resources_aggregation_rebuild SYNC;
CREATE TABLE unit_io_resources_aggregation_rebuild
(
    start_window_datetime DateTime('UTC'),
    end_window_datetime DateTime('UTC') MATERIALIZED start_window_datetime + INTERVAL 1 HOUR,
    unit_io_uuid UUID,
    total_requests UInt64,
    total_bytes UInt64,
    total_datapipe_bytes_increment UInt64,
    CONSTRAINT start_on_hour CHECK start_window_datetime = toStartOfHour(start_window_datetime)
)
ENGINE = SummingMergeTree((total_requests, total_bytes, total_datapipe_bytes_increment))
PARTITION BY toYYYYMM(start_window_datetime)
ORDER BY (unit_io_uuid, start_window_datetime)
TTL end_window_datetime + INTERVAL 90 DAY
SETTINGS non_replicated_deduplication_window = 1000;

INSERT INTO unit_io_resources_aggregation_rebuild (start_window_datetime, unit_io_uuid, total_requests, total_bytes, total_datapipe_bytes_increment)
SELECT start_window_datetime, unit_io_uuid, total_requests, total_bytes, total_datapipe_bytes_increment FROM unit_io_resources_aggregation;
EXCHANGE TABLES unit_io_resources_aggregation AND unit_io_resources_aggregation_rebuild;
DROP TABLE IF EXISTS unit_io_resources_aggregation_rebuild SYNC;

DROP TABLE IF EXISTS unit_io_storage_hours SYNC;
