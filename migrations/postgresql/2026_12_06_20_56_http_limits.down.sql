ALTER TABLE instance_settings
    DROP COLUMN pu_http_limit_mode,
    DROP COLUMN pu_http_global_rps,
    DROP COLUMN pu_http_anonymous_rps,
    DROP COLUMN pu_http_agent_rps;
