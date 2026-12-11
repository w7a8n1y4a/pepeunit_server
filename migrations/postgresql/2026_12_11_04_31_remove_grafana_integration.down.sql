ALTER TABLE public.instance_settings ADD COLUMN pu_ff_grafana_integration_enable boolean DEFAULT false NOT NULL;
ALTER TABLE public.users
    ADD COLUMN grafana_org_name uuid DEFAULT gen_random_uuid() NOT NULL,
    ADD COLUMN grafana_org_id character varying;
ALTER TABLE public.dashboards ADD COLUMN grafana_uuid uuid;
UPDATE public.dashboards SET grafana_uuid = uuid;
ALTER TABLE public.dashboards ALTER COLUMN grafana_uuid SET NOT NULL;
