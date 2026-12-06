ALTER TABLE instance_settings
    ADD COLUMN pu_http_limit_mode text NOT NULL DEFAULT 'enforce' CHECK (pu_http_limit_mode IN ('observe', 'enforce')),
    ADD COLUMN pu_http_global_rps integer NOT NULL DEFAULT 2000 CHECK (pu_http_global_rps BETWEEN 1 AND 100000),
    ADD COLUMN pu_http_anonymous_rps integer NOT NULL DEFAULT 30 CHECK (pu_http_anonymous_rps BETWEEN 1 AND 100000),
    ADD COLUMN pu_http_agent_rps integer NOT NULL DEFAULT 60 CHECK (pu_http_agent_rps BETWEEN 1 AND 100000);
