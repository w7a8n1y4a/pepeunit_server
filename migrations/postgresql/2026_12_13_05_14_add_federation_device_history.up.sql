CREATE TABLE public.federation_device_hours (
    sample_at timestamp with time zone PRIMARY KEY,
    device_count bigint NOT NULL CHECK (device_count >= 0),
    CHECK (sample_at = date_trunc('hour', sample_at, 'UTC'))
);

CREATE INDEX ix_peers_trust_status_last_success_datetime
    ON public.peers (trust_status, last_success_datetime);
