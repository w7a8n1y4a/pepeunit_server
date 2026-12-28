DROP INDEX public.links_local_proposal, public.links_external_pair, public.links_external_creator, public.links_active_outputs;
DELETE FROM public.links WHERE remote_instance_key_hash IS NOT NULL OR status IN ('Pending', 'Deleted');
ALTER TABLE public.links
    DROP CONSTRAINT links_federation_contract,
    DROP CONSTRAINT links_external_proposal,
    DROP COLUMN remote_instance_key_hash,
    DROP COLUMN remote_unit_io_uuid,
    DROP COLUMN proposal_uuid,
    DROP COLUMN contract,
    DROP COLUMN output_declaration,
    DROP COLUMN status,
    DROP COLUMN last_delivery_error;

DROP INDEX peers_next_poll;
DROP INDEX peers_public_address;

DELETE FROM peers WHERE url = '';
UPDATE peers SET url = url || '/api/v1/instance',
    trust_status = CASE WHEN trust_status = 'Blocked' THEN 'Blocking' ELSE 'Pending' END,
    state = NULL, last_collection_status = NULL;

ALTER TABLE peers ADD CONSTRAINT peers_url_key UNIQUE (url),
    DROP COLUMN instance_key_hash, DROP COLUMN public_key, DROP COLUMN relay_instance_key_hashes,
    DROP COLUMN supported_protocol_versions, DROP COLUMN deprecated_protocol_versions,
    DROP COLUMN block_reason, DROP COLUMN next_poll_datetime,
    DROP COLUMN next_publication_datetime;

ALTER TABLE instance_settings DROP COLUMN pu_instance_grpc_timeout,
    DROP COLUMN pu_instance_unit_io_ttl, DROP COLUMN pu_instance_ntp_tolerance,
    DROP COLUMN pu_instance_federation_publication_interval;

ALTER TABLE repo DROP COLUMN is_creation_blocked;
ALTER TABLE units DROP COLUMN cipher_env_override;
