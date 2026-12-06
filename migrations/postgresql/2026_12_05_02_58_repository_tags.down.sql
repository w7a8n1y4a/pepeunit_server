ALTER TABLE units
    DROP CONSTRAINT unit_automatic_asset_required,
    DROP COLUMN target_firmware_asset,
    DROP COLUMN target_repository_tag_uuid,
    DROP COLUMN current_repository_tag_uuid,
    ADD COLUMN target_commit character varying,
    ADD COLUMN current_commit_version character varying,
    ADD COLUMN target_firmware_platform character varying DEFAULT 'null',
    ADD COLUMN is_compilable_unit boolean NOT NULL DEFAULT false,
    ADD COLUMN is_only_tag_update boolean NOT NULL DEFAULT true;

DROP TABLE repository_tags;

ALTER TABLE instance_settings ADD COLUMN pu_instance_repo_max_size integer NOT NULL DEFAULT 50;

ALTER TABLE repo
    DROP COLUMN branches,
    DROP COLUMN latest_release,
    ADD COLUMN local_repository_size integer NOT NULL,
    ADD COLUMN releases_data character varying;
