CREATE INDEX ix_links_input_uuid ON public.links (input_uuid);
CREATE INDEX ix_links_output_uuid ON public.links (output_uuid);
CREATE INDEX ix_mtm_panels_unit_ios_unit_io_uuid ON public.mtm_panels_unit_ios (unit_io_uuid);
CREATE INDEX ix_permissions_agent_unit_uuid ON public.permissions (agent_unit_uuid);
CREATE INDEX ix_permissions_resource_unit_io_uuid ON public.permissions (resource_unit_io_uuid);
CREATE INDEX ix_permissions_resource_unit_uuid ON public.permissions (resource_unit_uuid);
