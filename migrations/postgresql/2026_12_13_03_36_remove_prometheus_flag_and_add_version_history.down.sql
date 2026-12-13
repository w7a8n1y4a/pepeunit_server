DROP TABLE public.federation_version_days;

ALTER TABLE public.instance_settings ADD COLUMN pu_ff_prometheus_enable boolean DEFAULT true NOT NULL;
