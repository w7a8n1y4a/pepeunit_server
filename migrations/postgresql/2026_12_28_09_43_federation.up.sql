ALTER TABLE units ADD COLUMN cipher_env_override text;

ALTER TABLE repo ADD COLUMN is_creation_blocked boolean NOT NULL DEFAULT false;

ALTER TABLE instance_settings
    ADD COLUMN pu_instance_grpc_timeout double precision NOT NULL DEFAULT 10 CHECK (pu_instance_grpc_timeout BETWEEN 1 AND 120),
    ADD COLUMN pu_instance_unit_io_ttl double precision NOT NULL DEFAULT 20 CHECK (pu_instance_unit_io_ttl BETWEEN 1 AND 20),
    ADD COLUMN pu_instance_ntp_tolerance double precision NOT NULL DEFAULT 1 CHECK (pu_instance_ntp_tolerance BETWEEN 0.001 AND 5),
    ADD COLUMN pu_instance_federation_publication_interval double precision NOT NULL DEFAULT 28800 CHECK (pu_instance_federation_publication_interval BETWEEN 10800 AND 57600);

ALTER TABLE peers DROP CONSTRAINT peers_url_key,
    ADD COLUMN instance_key_hash text UNIQUE,
    ADD COLUMN public_key bytea,
    ADD COLUMN relay_instance_key_hashes text[] NOT NULL DEFAULT '{}',
    ADD COLUMN supported_protocol_versions text[] NOT NULL DEFAULT '{}',
    ADD COLUMN deprecated_protocol_versions text[] NOT NULL DEFAULT '{}',
    ADD COLUMN block_reason text,
    ADD COLUMN next_poll_datetime timestamptz,
    ADD COLUMN next_publication_datetime timestamptz;

UPDATE peers SET trust_status = CASE WHEN trust_status = 'Blocking' THEN 'Blocked' ELSE 'New' END,
    url = regexp_replace(url, '/api/v1/instance/?$', ''),
    last_ping = NULL, last_collection_status = NULL, last_collection_error = NULL,
    last_success_datetime = NULL, state = NULL, consecutive_success_count = 0,
    create_datetime = now() AT TIME ZONE 'UTC';

CREATE UNIQUE INDEX peers_public_address ON peers(url) WHERE url <> '';
CREATE INDEX peers_next_poll ON peers(next_poll_datetime) WHERE trust_status <> 'Blocked';

ALTER TABLE public.links
    ADD COLUMN remote_instance_key_hash text,
    ADD COLUMN remote_unit_io_uuid uuid,
    ADD COLUMN proposal_uuid uuid,
    ADD COLUMN contract jsonb,
    ADD COLUMN output_declaration jsonb,
    ADD COLUMN status text,
    ADD COLUMN last_delivery_error text,
    ADD CONSTRAINT links_federation_contract CHECK (
        (remote_instance_key_hash IS NULL AND remote_unit_io_uuid IS NULL AND proposal_uuid IS NULL
            AND contract IS NULL AND output_declaration IS NULL AND status IS NULL AND last_delivery_error IS NULL)
        OR
        (proposal_uuid IS NOT NULL AND creator_uuid IS NOT NULL AND (
                (remote_instance_key_hash IS NOT NULL AND remote_instance_key_hash ~ '^[0-9a-f]{64}$'
                    AND remote_unit_io_uuid IS NOT NULL AND num_nonnulls(input_uuid, output_uuid) = 1)
                OR (remote_instance_key_hash IS NULL AND remote_unit_io_uuid IS NULL
                    AND num_nonnulls(input_uuid, output_uuid) = 2))
            AND contract IS NOT NULL AND output_declaration IS NOT NULL
            AND contract ?& ARRAY['payload', 'output_signature', 'output_public_key']
            AND status IS NOT NULL AND status IN ('Pending', 'Active', 'Deleted')
            AND (status <> 'Active' OR (contract->>'input_public_key' IS NOT NULL AND contract->>'input_signature' IS NOT NULL)))
    ),
    ADD CONSTRAINT links_external_proposal UNIQUE (remote_instance_key_hash, proposal_uuid);

CREATE UNIQUE INDEX links_local_proposal ON public.links (proposal_uuid)
    WHERE remote_instance_key_hash IS NULL AND proposal_uuid IS NOT NULL;
CREATE UNIQUE INDEX links_external_pair ON public.links
    (COALESCE(input_uuid, output_uuid), remote_instance_key_hash, remote_unit_io_uuid)
    WHERE remote_instance_key_hash IS NOT NULL AND status <> 'Deleted';
CREATE INDEX links_external_creator ON public.links (creator_uuid, uuid);
CREATE INDEX links_active_outputs ON public.links (output_uuid)
    WHERE remote_instance_key_hash IS NOT NULL AND status = 'Active';
