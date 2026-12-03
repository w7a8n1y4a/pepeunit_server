DROP TABLE public.mtm_unit_groups_units;

ALTER TABLE public.unit_groups DROP CONSTRAINT unit_groups_icon_uuid_fkey;

DELETE FROM public.icons AS icon
USING public.unit_groups AS unit_group
WHERE icon.uuid = unit_group.icon_uuid
  AND NOT EXISTS (SELECT 1 FROM public.instance_settings WHERE icon_uuid = icon.uuid)
  AND NOT EXISTS (SELECT 1 FROM public.repo WHERE icon_uuid = icon.uuid)
  AND NOT EXISTS (SELECT 1 FROM public.units WHERE icon_uuid = icon.uuid)
  AND NOT EXISTS (SELECT 1 FROM public.users WHERE icon_uuid = icon.uuid);

DROP TABLE public.unit_groups;

ALTER TABLE public.instance_settings DROP COLUMN pu_instance_user_max_group;
