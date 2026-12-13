ALTER TABLE public.instance_settings DROP COLUMN pu_ff_prometheus_enable;

CREATE TABLE public.federation_version_days (
    day date PRIMARY KEY,
    observed_at timestamp with time zone NOT NULL,
    counts jsonb NOT NULL,
    CHECK (day = (observed_at AT TIME ZONE 'UTC')::date),
    CHECK (jsonb_typeof(counts) = 'object')
);
