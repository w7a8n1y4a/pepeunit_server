ALTER TABLE repo
    DROP COLUMN local_repository_size,
    DROP COLUMN releases_data,
    ADD COLUMN branches text[] NOT NULL DEFAULT '{}',
    ADD COLUMN latest_release jsonb;

ALTER TABLE instance_settings DROP COLUMN pu_instance_repo_max_size;

CREATE TABLE repository_tags (
    uuid uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    repo_uuid uuid NOT NULL REFERENCES repo(uuid) ON DELETE CASCADE,
    tag_name text NOT NULL,
    available_branches text[] NOT NULL,
    unit_yml_file bytea NOT NULL,
    release_publish_datetime timestamptz,
    assets jsonb,
    UNIQUE (repo_uuid, uuid),
    UNIQUE (repo_uuid, tag_name)
);

CREATE INDEX repository_tags_release_order_idx
    ON repository_tags (repo_uuid, release_publish_datetime DESC NULLS LAST, tag_name COLLATE "C");

ALTER TABLE units
    DROP COLUMN target_commit,
    DROP COLUMN current_commit_version,
    DROP COLUMN target_firmware_platform,
    DROP COLUMN is_compilable_unit,
    DROP COLUMN is_only_tag_update,
    ADD COLUMN target_firmware_asset text CHECK (target_firmware_asset <> ''),
    ADD COLUMN target_repository_tag_uuid uuid,
    ADD COLUMN current_repository_tag_uuid uuid,
    ADD CONSTRAINT unit_automatic_asset_required
        CHECK (NOT is_auto_update_unit OR target_firmware_asset IS NOT NULL),
    ADD FOREIGN KEY (repo_uuid, target_repository_tag_uuid)
        REFERENCES repository_tags (repo_uuid, uuid) ON DELETE SET NULL (target_repository_tag_uuid),
    ADD FOREIGN KEY (repo_uuid, current_repository_tag_uuid)
        REFERENCES repository_tags (repo_uuid, uuid) ON DELETE SET NULL (current_repository_tag_uuid);

CREATE INDEX units_target_repository_tag_idx ON units (repo_uuid, target_repository_tag_uuid)
    WHERE target_repository_tag_uuid IS NOT NULL;
CREATE INDEX units_current_repository_tag_idx ON units (repo_uuid, current_repository_tag_uuid)
    WHERE current_repository_tag_uuid IS NOT NULL;
