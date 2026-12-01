CREATE TABLE IF NOT EXISTS unit_logs
(
    uuid UUID,
    level Enum8('Debug' = 1, 'Info' = 2, 'Warning' = 3, 'Error' = 4, 'Critical' = 5),
    unit_uuid UUID,
    text String,
    create_datetime DateTime64(3),
    expiration_datetime DateTime
)
ENGINE = MergeTree()
ORDER BY (unit_uuid, create_datetime)
TTL expiration_datetime
SETTINGS merge_with_ttl_timeout = 600;

CREATE TABLE IF NOT EXISTS n_last_entry
(
    unit_io_uuid UUID,
    state String,
    state_type Enum8('Number' = 1, 'Text' = 2),
    create_datetime DateTime64(3),
    max_count UInt32,
    size UInt32
)
ENGINE = MergeTree()
ORDER BY (unit_io_uuid, create_datetime)
PRIMARY KEY (unit_io_uuid, create_datetime)
SETTINGS
    merge_with_ttl_timeout = 600,
    index_granularity = 128;

CREATE TABLE IF NOT EXISTS window_entry
(
    unit_io_uuid UUID,
    state String,
    state_type Enum8('Number' = 1, 'Text' = 2),
    create_datetime DateTime64(3),
    expiration_datetime DateTime,
    size UInt32
)
ENGINE = MergeTree()
ORDER BY (unit_io_uuid, create_datetime)
PRIMARY KEY (unit_io_uuid, create_datetime)
TTL expiration_datetime
SETTINGS
    merge_with_ttl_timeout = 600,
    index_granularity = 128;

CREATE TABLE IF NOT EXISTS aggregation_entry
(
    unit_io_uuid UUID,
    state Float64,
    aggregation_type Enum8('Avg' = 1, 'Min' = 2, 'Max' = 3, 'Sum' = 4),
    time_window_size UInt32,
    create_datetime DateTime64(3),
    start_window_datetime DateTime64(3),
    end_window_datetime DateTime64(3)
)
ENGINE = MergeTree()
ORDER BY (unit_io_uuid, start_window_datetime)
PRIMARY KEY (unit_io_uuid, start_window_datetime)
SETTINGS
    index_granularity = 128;

CREATE TABLE IF NOT EXISTS unit_io_resources_aggregation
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

CREATE TABLE IF NOT EXISTS instance_resources_samples
(
    create_datetime DateTime('UTC'),
    cpu_percent Float64,
    ram_percent Float64,
    network_width_percent Float64,
    pu_instance_network_speed_limit UInt64,
    pg_disk_percent Float64,
    cc_disk_percent Float64
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(create_datetime)
ORDER BY create_datetime
TTL create_datetime + INTERVAL 90 DAY;
