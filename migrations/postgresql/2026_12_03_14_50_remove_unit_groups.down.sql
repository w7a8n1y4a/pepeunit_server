ALTER TABLE public.instance_settings
    ADD COLUMN pu_instance_user_max_group integer DEFAULT 16 NOT NULL;

CREATE TABLE public.unit_groups (
    uuid uuid NOT NULL,
    icon_uuid uuid NOT NULL,
    name character varying NOT NULL,
    create_datetime timestamp without time zone NOT NULL,
    creator_uuid uuid NOT NULL,
    CONSTRAINT unit_groups_pkey PRIMARY KEY (uuid),
    CONSTRAINT unit_groups_creator_name_key UNIQUE (creator_uuid, name),
    CONSTRAINT unit_groups_creator_uuid_fkey FOREIGN KEY (creator_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE,
    CONSTRAINT unit_groups_icon_uuid_fkey FOREIGN KEY (icon_uuid) REFERENCES public.icons(uuid) ON DELETE RESTRICT
);

CREATE TABLE public.mtm_unit_groups_units (
    uuid uuid NOT NULL,
    unit_group_uuid uuid NOT NULL,
    unit_uuid uuid NOT NULL,
    CONSTRAINT mtm_unit_groups_units_pkey PRIMARY KEY (uuid),
    CONSTRAINT mtm_unit_groups_units_pair_key UNIQUE (unit_group_uuid, unit_uuid),
    CONSTRAINT mtm_unit_groups_units_unit_group_uuid_fkey FOREIGN KEY (unit_group_uuid) REFERENCES public.unit_groups(uuid) ON DELETE CASCADE,
    CONSTRAINT mtm_unit_groups_units_unit_uuid_fkey FOREIGN KEY (unit_uuid) REFERENCES public.units(uuid) ON DELETE CASCADE
);

CREATE INDEX ix_unit_groups_icon_uuid ON public.unit_groups (icon_uuid);
CREATE INDEX ix_unit_groups_uuid ON public.unit_groups (uuid);
CREATE INDEX ix_mtm_unit_groups_units_unit_uuid ON public.mtm_unit_groups_units (unit_uuid);
CREATE INDEX ix_mtm_unit_groups_units_uuid ON public.mtm_unit_groups_units (uuid);

CREATE TRIGGER unit_groups_icon_delete AFTER DELETE ON public.unit_groups FOR EACH ROW EXECUTE FUNCTION public.icons_delete_linked();
