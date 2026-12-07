ALTER TABLE instance_settings
    ADD COLUMN pu_instance_unit_log_expiration integer DEFAULT 86400 NOT NULL;
