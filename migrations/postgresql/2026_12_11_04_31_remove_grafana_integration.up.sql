ALTER TABLE public.instance_settings DROP COLUMN pu_ff_grafana_integration_enable;
ALTER TABLE public.users DROP COLUMN grafana_org_name, DROP COLUMN grafana_org_id;
ALTER TABLE public.dashboards DROP COLUMN grafana_uuid;
