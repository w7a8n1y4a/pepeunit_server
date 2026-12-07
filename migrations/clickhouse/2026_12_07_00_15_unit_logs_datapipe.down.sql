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
