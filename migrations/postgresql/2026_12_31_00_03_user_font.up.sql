ALTER TABLE users
    ADD COLUMN font text NOT NULL DEFAULT 'gost_type_b' CHECK (font IN (
        'gost_type_a', 'gost_type_b', 'fira_code', 'lato', 'open_sans', 'roboto', 'inter'
    ));
