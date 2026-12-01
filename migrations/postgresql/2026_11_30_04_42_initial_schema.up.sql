CREATE FUNCTION public.icons_delete_linked() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
        BEGIN
            IF OLD.icon_uuid IS NOT NULL THEN
                DELETE FROM icons WHERE uuid = OLD.icon_uuid;
            END IF;
            RETURN OLD;
        END;
        $$;

CREATE TABLE public.dashboard_panels (
    uuid uuid NOT NULL,
    type character varying NOT NULL,
    title character varying NOT NULL,
    create_datetime timestamp without time zone NOT NULL,
    creator_uuid uuid,
    dashboard_uuid uuid
);

CREATE TABLE public.dashboards (
    uuid uuid NOT NULL,
    grafana_uuid uuid NOT NULL,
    name character varying NOT NULL,
    dashboard_url character varying,
    inc_last_version integer,
    create_datetime timestamp without time zone NOT NULL,
    creator_uuid uuid,
    sync_status character varying,
    sync_error character varying,
    sync_last_datetime timestamp without time zone
);

CREATE TABLE public.icons (
    uuid uuid NOT NULL,
    image_bin bytea NOT NULL,
    create_datetime timestamp without time zone NOT NULL,
    size integer NOT NULL,
    image_hash character varying(32) NOT NULL
);

CREATE TABLE public.instance_settings (
    uuid uuid NOT NULL,
    icon_uuid uuid NOT NULL,
    pu_datapipe_buffer_flush_interval integer DEFAULT 5 NOT NULL,
    pu_datapipe_buffer_max_size integer DEFAULT 1000 NOT NULL,
    pu_datapipe_config_sync_interval integer DEFAULT 60 NOT NULL,
    pu_datapipe_default_last_value_enable boolean DEFAULT true CONSTRAINT instance_settings_pu_datapipe_default_last_value_enabl_not_null NOT NULL,
    pu_datapipe_limit_unit_io_per_one_panel integer DEFAULT 10 CONSTRAINT instance_settings_pu_datapipe_limit_unit_io_per_one__not_null NOT NULL,
    pu_datapipe_mqtt_keepalive integer DEFAULT 60 NOT NULL,
    pu_datapipe_nrecords_cleanup_interval integer DEFAULT 3600 CONSTRAINT instance_settings_pu_datapipe_nrecords_cleanup_interva_not_null NOT NULL,
    pu_ff_datapipe_enable boolean DEFAULT true NOT NULL,
    pu_ff_federation_enable boolean DEFAULT true NOT NULL,
    pu_ff_grafana_integration_enable boolean DEFAULT true NOT NULL,
    pu_ff_notification_enable boolean DEFAULT true NOT NULL,
    pu_ff_prometheus_enable boolean DEFAULT true NOT NULL,
    pu_ff_telegram_bot_enable boolean DEFAULT false NOT NULL,
    pu_instance_cipher_max_length integer DEFAULT 1000000 NOT NULL,
    pu_instance_github_token_name character varying(128) DEFAULT '' NOT NULL,
    pu_instance_github_token_pat character varying(128) DEFAULT '' NOT NULL,
    pu_instance_http_connect_timeout double precision DEFAULT 15.0 NOT NULL,
    pu_instance_http_timeout double precision DEFAULT 30.0 NOT NULL,
    pu_instance_lat double precision,
    pu_instance_log_format character varying(16) DEFAULT 'json' NOT NULL,
    pu_instance_log_min_level character varying(16) DEFAULT 'INFO' NOT NULL,
    pu_instance_lon double precision,
    pu_instance_max_pagination_size integer DEFAULT 100 NOT NULL,
    pu_instance_max_state_size integer DEFAULT 4096 NOT NULL,
    pu_instance_owner_email character varying(128) DEFAULT '' NOT NULL,
    pu_instance_owner_tg character varying(128) DEFAULT '' NOT NULL,
    pu_instance_repo_max_size integer DEFAULT 50 NOT NULL,
    pu_instance_repo_min_interval_sync integer DEFAULT 10 NOT NULL,
    pu_instance_retention_days integer DEFAULT 60 NOT NULL,
    pu_instance_unit_log_expiration integer DEFAULT 86400 NOT NULL,
    pu_instance_unit_state_send_interval integer DEFAULT 60 NOT NULL,
    pu_instance_user_auth_token_expiration integer DEFAULT 2678400 CONSTRAINT instance_settings_pu_instance_user_auth_token_expirati_not_null NOT NULL,
    pu_instance_user_max_count integer DEFAULT 1024 NOT NULL,
    pu_instance_user_max_group integer DEFAULT 16 NOT NULL,
    pu_mqtt_client_max_bytes_rate character varying(64) DEFAULT '1MB/s' NOT NULL,
    pu_mqtt_client_max_messages_rate character varying(64) DEFAULT '30/s' NOT NULL,
    pu_mqtt_keepalive integer DEFAULT 60 NOT NULL,
    pu_mqtt_max_client_connection_rate character varying(64) DEFAULT '20/s' NOT NULL,
    pu_mqtt_max_client_id_len integer DEFAULT 512 NOT NULL,
    pu_mqtt_max_clients integer DEFAULT 1024 NOT NULL,
    pu_mqtt_max_len_message_queue integer DEFAULT 128 NOT NULL,
    pu_mqtt_max_payload_size integer DEFAULT 256 NOT NULL,
    pu_mqtt_max_qos integer DEFAULT 2 NOT NULL,
    pu_mqtt_max_topic_alias integer DEFAULT 128 NOT NULL,
    pu_mqtt_max_topic_levels integer DEFAULT 5 NOT NULL,
    pu_notification_data_pipe_alert_batch integer DEFAULT 100 CONSTRAINT instance_settings_pu_notification_data_pipe_alert_batc_not_null NOT NULL,
    pu_notification_small_text_limit integer DEFAULT 48 NOT NULL,
    pu_notification_stream_maxlen integer DEFAULT 100 NOT NULL,
    pu_notification_telegram_alert_text_limit integer DEFAULT 4000 CONSTRAINT instance_settings_pu_notification_telegram_alert_text__not_null NOT NULL,
    pu_notification_telegram_instance_rate integer DEFAULT 20 CONSTRAINT instance_settings_pu_notification_telegram_instance_ra_not_null NOT NULL,
    pu_notification_telegram_user_interval_seconds double precision DEFAULT 2 CONSTRAINT instance_settings_pu_notification_telegram_user_interv_not_null NOT NULL,
    pu_telegram_bot_link character varying(512) DEFAULT '' NOT NULL,
    pu_telegram_bot_mode character varying(16) DEFAULT 'pooling' NOT NULL,
    pu_telegram_git_hash_length integer DEFAULT 8 NOT NULL,
    pu_telegram_header_entity_length integer DEFAULT 15 NOT NULL,
    pu_telegram_items_per_page integer DEFAULT 7 NOT NULL,
    pu_telegram_proxy_url character varying(512) DEFAULT '' NOT NULL,
    pu_telegram_token character varying(128) DEFAULT '' NOT NULL,
    pu_instance_pg_size_limit bigint DEFAULT 1073741824 NOT NULL,
    pu_instance_cc_size_limit bigint DEFAULT 1073741824 NOT NULL,
    pu_instance_network_speed_limit bigint DEFAULT 16777216 NOT NULL,
    pu_instance_network_monthly_traffic_limit bigint DEFAULT '3298534883328'::bigint CONSTRAINT instance_settings_pu_instance_network_monthly_traffic__not_null NOT NULL,
    pu_instance_network_traffic_reset_day integer DEFAULT 1 CONSTRAINT instance_settings_pu_instance_network_traffic_reset_da_not_null NOT NULL,
    CONSTRAINT instance_settings_resource_limits_check CHECK (((pu_instance_pg_size_limit > 0) AND (pu_instance_cc_size_limit > 0) AND (pu_instance_network_speed_limit > 0) AND (pu_instance_network_monthly_traffic_limit > 0) AND ((pu_instance_network_traffic_reset_day >= 1) AND (pu_instance_network_traffic_reset_day <= 31))))
);

CREATE TABLE public.links (
    uuid uuid NOT NULL,
    output_uuid uuid,
    input_uuid uuid,
    creator_uuid uuid
);

CREATE TABLE public.mtm_panels_unit_ios (
    uuid uuid NOT NULL,
    is_last_data boolean NOT NULL,
    create_datetime timestamp without time zone NOT NULL,
    creator_uuid uuid,
    unit_io_uuid uuid,
    dashboard_panels_uuid uuid,
    is_forced_to_json boolean DEFAULT false NOT NULL
);

CREATE TABLE public.mtm_unit_groups_units (
    uuid uuid NOT NULL,
    unit_group_uuid uuid NOT NULL,
    unit_uuid uuid NOT NULL
);

CREATE TABLE public.notification_settings (
    uuid uuid NOT NULL,
    user_uuid uuid NOT NULL,
    is_scheduled_alert_enable boolean NOT NULL,
    scheduled_notification_time character varying(5) NOT NULL,
    is_data_pipe_alert_enable boolean NOT NULL,
    is_telegram_alert_enable boolean NOT NULL
);

CREATE TABLE public.notifications (
    uuid uuid NOT NULL,
    create_datetime timestamp without time zone NOT NULL,
    type character varying NOT NULL,
    data jsonb NOT NULL,
    is_read boolean NOT NULL,
    read_datetime timestamp without time zone,
    small_text character varying(96),
    table_text text,
    big_text text,
    is_processed boolean NOT NULL,
    user_uuid uuid NOT NULL
);

CREATE TABLE public.operation_tasks (
    uuid uuid NOT NULL,
    create_datetime timestamp without time zone NOT NULL,
    start_datetime timestamp without time zone,
    finish_datetime timestamp without time zone,
    status character varying NOT NULL,
    result character varying,
    task_type character varying NOT NULL,
    creator_uuid uuid NOT NULL
);

CREATE TABLE public.peers (
    uuid uuid NOT NULL,
    url character varying NOT NULL,
    trust_status character varying NOT NULL,
    last_ping double precision,
    last_collection_status character varying,
    last_success_datetime timestamp without time zone,
    last_attempt_datetime timestamp without time zone,
    consecutive_success_count integer NOT NULL,
    last_collection_error character varying(256),
    state jsonb,
    create_datetime timestamp without time zone NOT NULL
);

CREATE TABLE public.permissions (
    uuid uuid NOT NULL,
    agent_type character varying NOT NULL,
    resource_type character varying NOT NULL,
    agent_user_uuid uuid,
    agent_unit_uuid uuid,
    resource_unit_uuid uuid,
    resource_unit_io_uuid uuid
);

CREATE TABLE public.repo (
    uuid uuid NOT NULL,
    platform character varying NOT NULL,
    repository_url character varying NOT NULL,
    is_public_repository boolean NOT NULL,
    local_repository_size integer NOT NULL,
    sync_status character varying,
    sync_error character varying,
    sync_last_datetime timestamp without time zone,
    create_datetime timestamp without time zone NOT NULL,
    last_update_datetime timestamp without time zone NOT NULL,
    creator_uuid uuid,
    releases_data character varying,
    cipher_credentials_private_repository character varying,
    icon_uuid uuid NOT NULL,
    is_have_front_unit_yml boolean DEFAULT false NOT NULL,
    front_unit_yml_search jsonb
);

CREATE TABLE public.unit_groups (
    uuid uuid NOT NULL,
    icon_uuid uuid NOT NULL,
    name character varying NOT NULL,
    create_datetime timestamp without time zone NOT NULL,
    creator_uuid uuid NOT NULL
);

CREATE TABLE public.units (
    uuid uuid NOT NULL,
    visibility_level character varying NOT NULL,
    name character varying NOT NULL,
    create_datetime timestamp without time zone NOT NULL,
    is_auto_update_unit boolean DEFAULT true CONSTRAINT units_is_auto_update_from_repo_unit_not_null NOT NULL,
    target_branch character varying NOT NULL,
    target_commit character varying,
    last_update_datetime timestamp without time zone NOT NULL,
    unit_state_dict character varying,
    current_commit_version character varying,
    cipher_env_dict character varying,
    creator_uuid uuid,
    target_firmware_platform character varying DEFAULT 'null'::character varying,
    firmware_update_status character varying,
    firmware_update_error character varying,
    last_firmware_update_datetime timestamp without time zone,
    cipher_state_storage character varying,
    icon_uuid uuid NOT NULL,
    is_compilable_unit boolean DEFAULT false NOT NULL,
    is_only_tag_update boolean DEFAULT true NOT NULL,
    repo_uuid uuid NOT NULL
);

CREATE TABLE public.units_io (
    uuid uuid NOT NULL,
    type character varying NOT NULL,
    visibility_level character varying NOT NULL,
    is_rewritable_input boolean NOT NULL,
    topic_name character varying NOT NULL,
    create_datetime timestamp without time zone NOT NULL,
    state character varying,
    creator_uuid uuid,
    unit_uuid uuid,
    last_update_datetime timestamp without time zone DEFAULT '2025-01-25 00:00:00'::timestamp without time zone NOT NULL,
    is_data_pipe_active boolean DEFAULT false NOT NULL,
    data_pipe_yml character varying,
    data_pipe_status character varying,
    data_pipe_error character varying,
    max_connections integer DEFAULT 10 NOT NULL,
    last_message_error character varying
);

CREATE TABLE public.users (
    uuid uuid NOT NULL,
    role character varying NOT NULL,
    status character varying NOT NULL,
    login character varying,
    telegram_chat_id character varying,
    create_datetime timestamp without time zone NOT NULL,
    grafana_org_name uuid DEFAULT gen_random_uuid() NOT NULL,
    grafana_org_id character varying,
    public_key character varying(4096) NOT NULL,
    hash_public_key character varying(64) NOT NULL,
    icon_uuid uuid NOT NULL
);

ALTER TABLE ONLY public.dashboard_panels
    ADD CONSTRAINT dashboard_panels_creator_title_key UNIQUE (creator_uuid, title);

ALTER TABLE ONLY public.dashboard_panels
    ADD CONSTRAINT dashboard_panels_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.dashboards
    ADD CONSTRAINT dashboards_creator_name_key UNIQUE (creator_uuid, name);

ALTER TABLE ONLY public.dashboards
    ADD CONSTRAINT dashboards_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.icons
    ADD CONSTRAINT icons_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.instance_settings
    ADD CONSTRAINT instance_settings_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.links
    ADD CONSTRAINT links_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.mtm_panels_unit_ios
    ADD CONSTRAINT mtm_panels_unit_ios_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.mtm_unit_groups_units
    ADD CONSTRAINT mtm_unit_groups_units_pair_key UNIQUE (unit_group_uuid, unit_uuid);

ALTER TABLE ONLY public.mtm_unit_groups_units
    ADD CONSTRAINT mtm_unit_groups_units_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.notification_settings
    ADD CONSTRAINT notification_settings_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.notification_settings
    ADD CONSTRAINT notification_settings_user_uuid_key UNIQUE (user_uuid);

ALTER TABLE ONLY public.notifications
    ADD CONSTRAINT notifications_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.operation_tasks
    ADD CONSTRAINT operation_tasks_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.peers
    ADD CONSTRAINT peers_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.peers
    ADD CONSTRAINT peers_url_key UNIQUE (url);

ALTER TABLE ONLY public.permissions
    ADD CONSTRAINT permissions_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.repo
    ADD CONSTRAINT repo_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.repo
    ADD CONSTRAINT repo_repository_url_key UNIQUE (repository_url);

ALTER TABLE ONLY public.unit_groups
    ADD CONSTRAINT unit_groups_creator_name_key UNIQUE (creator_uuid, name);

ALTER TABLE ONLY public.unit_groups
    ADD CONSTRAINT unit_groups_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.units
    ADD CONSTRAINT units_creator_name_key UNIQUE (creator_uuid, name);

ALTER TABLE ONLY public.units_io
    ADD CONSTRAINT units_io_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.units_io
    ADD CONSTRAINT units_io_unit_topic_key UNIQUE (unit_uuid, topic_name);

ALTER TABLE ONLY public.units
    ADD CONSTRAINT units_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.permissions
    ADD CONSTRAINT uq_permissions_agent_resource UNIQUE NULLS NOT DISTINCT (agent_user_uuid, agent_unit_uuid, resource_unit_uuid, resource_unit_io_uuid);

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_hash_public_key_key UNIQUE (hash_public_key);

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_pkey PRIMARY KEY (uuid);

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_telegram_chat_id_key UNIQUE (telegram_chat_id);

CREATE INDEX ix_dashboard_panels_uuid ON public.dashboard_panels USING btree (uuid);

CREATE INDEX ix_dashboards_uuid ON public.dashboards USING btree (uuid);

CREATE INDEX ix_icons_image_hash ON public.icons USING btree (image_hash);

CREATE INDEX ix_icons_uuid ON public.icons USING btree (uuid);

CREATE INDEX ix_instance_settings_icon_uuid ON public.instance_settings USING btree (icon_uuid);

CREATE INDEX ix_links_uuid ON public.links USING btree (uuid);

CREATE INDEX ix_mtm_panels_unit_ios_uuid ON public.mtm_panels_unit_ios USING btree (uuid);

CREATE INDEX ix_mtm_unit_groups_units_unit_uuid ON public.mtm_unit_groups_units USING btree (unit_uuid);

CREATE INDEX ix_mtm_unit_groups_units_uuid ON public.mtm_unit_groups_units USING btree (uuid);

CREATE INDEX ix_notification_settings_uuid ON public.notification_settings USING btree (uuid);

CREATE INDEX ix_notifications_is_processed ON public.notifications USING btree (is_processed);

CREATE INDEX ix_notifications_type_create_datetime ON public.notifications USING btree (type, create_datetime);

CREATE INDEX ix_notifications_user_uuid ON public.notifications USING btree (user_uuid);

CREATE INDEX ix_notifications_uuid ON public.notifications USING btree (uuid);

CREATE INDEX ix_operation_tasks_uuid ON public.operation_tasks USING btree (uuid);

CREATE INDEX ix_peers_uuid ON public.peers USING btree (uuid);

CREATE INDEX ix_permissions_uuid ON public.permissions USING btree (uuid);

CREATE INDEX ix_repo_icon_uuid ON public.repo USING btree (icon_uuid);

CREATE INDEX ix_repo_uuid ON public.repo USING btree (uuid);

CREATE INDEX ix_unit_groups_icon_uuid ON public.unit_groups USING btree (icon_uuid);

CREATE INDEX ix_unit_groups_uuid ON public.unit_groups USING btree (uuid);

CREATE INDEX ix_units_icon_uuid ON public.units USING btree (icon_uuid);

CREATE INDEX ix_units_io_uuid ON public.units_io USING btree (uuid);

CREATE INDEX ix_units_repo_uuid ON public.units USING btree (repo_uuid);

CREATE INDEX ix_units_uuid ON public.units USING btree (uuid);

CREATE INDEX ix_users_icon_uuid ON public.users USING btree (icon_uuid);

CREATE INDEX ix_users_uuid ON public.users USING btree (uuid);

CREATE UNIQUE INDEX users_public_key_key ON public.users USING btree (md5((public_key)::text));

CREATE TRIGGER instance_settings_icon_delete AFTER DELETE ON public.instance_settings FOR EACH ROW EXECUTE FUNCTION public.icons_delete_linked();

CREATE TRIGGER repository_registry_icon_delete AFTER DELETE ON public.repo FOR EACH ROW EXECUTE FUNCTION public.icons_delete_linked();

CREATE TRIGGER unit_groups_icon_delete AFTER DELETE ON public.unit_groups FOR EACH ROW EXECUTE FUNCTION public.icons_delete_linked();

CREATE TRIGGER units_icon_delete AFTER DELETE ON public.units FOR EACH ROW EXECUTE FUNCTION public.icons_delete_linked();

CREATE TRIGGER users_icon_delete AFTER DELETE ON public.users FOR EACH ROW EXECUTE FUNCTION public.icons_delete_linked();

ALTER TABLE ONLY public.dashboard_panels
    ADD CONSTRAINT dashboard_panels_creator_uuid_fkey FOREIGN KEY (creator_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.dashboard_panels
    ADD CONSTRAINT dashboard_panels_dashboard_uuid_fkey FOREIGN KEY (dashboard_uuid) REFERENCES public.dashboards(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.dashboards
    ADD CONSTRAINT dashboards_creator_uuid_fkey FOREIGN KEY (creator_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.instance_settings
    ADD CONSTRAINT instance_settings_icon_uuid_fkey FOREIGN KEY (icon_uuid) REFERENCES public.icons(uuid) ON DELETE RESTRICT;

ALTER TABLE ONLY public.links
    ADD CONSTRAINT links_creator_uuid_fkey FOREIGN KEY (creator_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.links
    ADD CONSTRAINT links_input_uuid_fkey FOREIGN KEY (input_uuid) REFERENCES public.units_io(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.links
    ADD CONSTRAINT links_output_uuid_fkey FOREIGN KEY (output_uuid) REFERENCES public.units_io(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.mtm_panels_unit_ios
    ADD CONSTRAINT mtm_panels_unit_ios_creator_uuid_fkey FOREIGN KEY (creator_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.mtm_panels_unit_ios
    ADD CONSTRAINT mtm_panels_unit_ios_dashboard_panels_uuid_fkey FOREIGN KEY (dashboard_panels_uuid) REFERENCES public.dashboard_panels(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.mtm_panels_unit_ios
    ADD CONSTRAINT mtm_panels_unit_ios_unit_io_uuid_fkey FOREIGN KEY (unit_io_uuid) REFERENCES public.units_io(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.mtm_unit_groups_units
    ADD CONSTRAINT mtm_unit_groups_units_unit_group_uuid_fkey FOREIGN KEY (unit_group_uuid) REFERENCES public.unit_groups(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.mtm_unit_groups_units
    ADD CONSTRAINT mtm_unit_groups_units_unit_uuid_fkey FOREIGN KEY (unit_uuid) REFERENCES public.units(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.notification_settings
    ADD CONSTRAINT notification_settings_user_uuid_fkey FOREIGN KEY (user_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.notifications
    ADD CONSTRAINT notifications_user_uuid_fkey FOREIGN KEY (user_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.operation_tasks
    ADD CONSTRAINT operation_tasks_creator_uuid_fkey FOREIGN KEY (creator_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.permissions
    ADD CONSTRAINT permissions_agent_unit_uuid_fkey FOREIGN KEY (agent_unit_uuid) REFERENCES public.units(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.permissions
    ADD CONSTRAINT permissions_agent_user_uuid_fkey FOREIGN KEY (agent_user_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.permissions
    ADD CONSTRAINT permissions_resource_unit_io_uuid_fkey FOREIGN KEY (resource_unit_io_uuid) REFERENCES public.units_io(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.permissions
    ADD CONSTRAINT permissions_resource_unit_uuid_fkey FOREIGN KEY (resource_unit_uuid) REFERENCES public.units(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.repo
    ADD CONSTRAINT repo_creator_uuid_fkey FOREIGN KEY (creator_uuid) REFERENCES public.users(uuid) ON DELETE SET NULL;

ALTER TABLE ONLY public.repo
    ADD CONSTRAINT repo_icon_uuid_fkey FOREIGN KEY (icon_uuid) REFERENCES public.icons(uuid) ON DELETE RESTRICT;

ALTER TABLE ONLY public.unit_groups
    ADD CONSTRAINT unit_groups_creator_uuid_fkey FOREIGN KEY (creator_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.unit_groups
    ADD CONSTRAINT unit_groups_icon_uuid_fkey FOREIGN KEY (icon_uuid) REFERENCES public.icons(uuid) ON DELETE RESTRICT;

ALTER TABLE ONLY public.units
    ADD CONSTRAINT units_creator_uuid_fkey FOREIGN KEY (creator_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.units
    ADD CONSTRAINT units_icon_uuid_fkey FOREIGN KEY (icon_uuid) REFERENCES public.icons(uuid) ON DELETE RESTRICT;

ALTER TABLE ONLY public.units_io
    ADD CONSTRAINT units_io_creator_uuid_fkey FOREIGN KEY (creator_uuid) REFERENCES public.users(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.units_io
    ADD CONSTRAINT units_io_unit_uuid_fkey FOREIGN KEY (unit_uuid) REFERENCES public.units(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.units
    ADD CONSTRAINT units_repo_uuid_fkey FOREIGN KEY (repo_uuid) REFERENCES public.repo(uuid) ON DELETE CASCADE;

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_icon_uuid_fkey FOREIGN KEY (icon_uuid) REFERENCES public.icons(uuid) ON DELETE RESTRICT;
