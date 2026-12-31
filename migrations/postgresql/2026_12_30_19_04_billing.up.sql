ALTER TABLE instance_settings
    ADD COLUMN pu_ff_billing_enable boolean NOT NULL DEFAULT false,
    ADD COLUMN pu_ff_registration_enable boolean NOT NULL DEFAULT true,
    ADD COLUMN pu_billing_resource_price numeric(78,0) NOT NULL DEFAULT 0 CHECK (pu_billing_resource_price >= 0),
    ADD COLUMN pu_billing_daily_bonus_credits numeric(78,0) NOT NULL DEFAULT 0 CHECK (pu_billing_daily_bonus_credits >= 0),
    ADD COLUMN pu_billing_calibrated_ops_per_second bigint CHECK (pu_billing_calibrated_ops_per_second > 0),
    ADD COLUMN pu_billing_calibrated_at timestamptz,
    ADD COLUMN pu_billing_eth_address text,
    ADD COLUMN pu_billing_eth_rpc_urls text[] NOT NULL DEFAULT ARRAY[
        'https://ethereum-rpc.publicnode.com',
        'https://eth.drpc.org',
        'https://eth.llamarpc.com',
        'https://eth.api.onfinality.io/public',
        'https://eth-mainnet.g.alchemy.com/public',
        'https://mainnet.gateway.tenderly.co',
        'https://public.1rpc.io/eth',
        'https://ethereum.public.blockpi.network/v1/rpc/public',
        'https://endpoints.omniatech.io/v1/eth/mainnet/public',
        'https://ethereum.rpc.subquery.network/public'
    ],
    ADD CONSTRAINT billing_configuration CHECK (NOT pu_ff_billing_enable OR (
        pu_billing_resource_price > 0 AND pu_billing_calibrated_ops_per_second IS NOT NULL
        AND pu_billing_calibrated_at IS NOT NULL AND pu_billing_eth_address IS NOT NULL
        AND cardinality(pu_billing_eth_rpc_urls) BETWEEN 2 AND 32
        AND pu_instance_pg_size_limit > 0 AND pu_instance_cc_size_limit > 0
    ));

ALTER TABLE users
    ADD COLUMN eth_address text UNIQUE CHECK (eth_address ~ '^0x[0-9a-f]{40}$'),
    ADD COLUMN eth_bound_at timestamptz,
    ADD COLUMN bonus_balance_wei numeric NOT NULL DEFAULT 0 CHECK (bonus_balance_wei >= 0 AND scale(bonus_balance_wei) = 0),
    ADD COLUMN is_billing_bonus_only boolean NOT NULL DEFAULT true,
    ADD COLUMN billing_daily_limit_wei numeric(78,0) NOT NULL DEFAULT 0 CHECK (billing_daily_limit_wei >= 0),
    ADD COLUMN is_billing_initialized boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT billing_wallet_bound CHECK ((eth_address IS NULL) = (eth_bound_at IS NULL));

CREATE TABLE billing_rate_hours (
    hour_utc timestamptz PRIMARY KEY CHECK (date_trunc('hour', hour_utc, 'UTC') = hour_utc),
    resource_price_wei numeric(78,0) NOT NULL CHECK (resource_price_wei > 0),
    daily_bonus_wei numeric(78,0) NOT NULL CHECK (daily_bonus_wei >= 0),
    calibrated_ops_per_second bigint NOT NULL CHECK (calibrated_ops_per_second > 0),
    storage_capacity_bytes bigint NOT NULL CHECK (storage_capacity_bytes > 0),
    minute_multipliers numeric[] NOT NULL DEFAULT array_fill(NULL::numeric, ARRAY[60]) CHECK (cardinality(minute_multipliers) = 60),
    closed_at timestamptz
);

CREATE TABLE billing_user_hours (
    user_uuid uuid NOT NULL REFERENCES users(uuid),
    hour_utc timestamptz NOT NULL REFERENCES billing_rate_hours(hour_utc),
    weighted_messages bigint NOT NULL CHECK (weighted_messages >= 0),
    stored_bytes bigint NOT NULL CHECK (stored_bytes >= 0),
    calculated_wei numeric NOT NULL CHECK (calculated_wei >= 0 AND scale(calculated_wei) = 0),
    effective_daily_limit_wei numeric(78,0) NOT NULL CHECK (effective_daily_limit_wei >= 0),
    bonus_debit_wei numeric NOT NULL CHECK (bonus_debit_wei >= 0 AND scale(bonus_debit_wei) = 0),
    main_debit_wei numeric NOT NULL CHECK (main_debit_wei >= 0 AND scale(main_debit_wei) = 0),
    PRIMARY KEY (user_uuid,hour_utc),
    CHECK (bonus_debit_wei + main_debit_wei <= least(calculated_wei,effective_daily_limit_wei))
);
CREATE INDEX billing_user_hours_time ON billing_user_hours(hour_utc);

CREATE TABLE billing_eth_deposits (
    chain_id bigint NOT NULL,
    tx_hash text NOT NULL,
    block_number bigint NOT NULL,
    block_hash text NOT NULL,
    from_address text NOT NULL,
    to_address text NOT NULL,
    amount_wei numeric(78,0) NOT NULL CHECK (amount_wei > 0),
    confirmed_at timestamptz NOT NULL,
    user_uuid uuid REFERENCES users(uuid),
    PRIMARY KEY (chain_id,tx_hash)
);
CREATE INDEX billing_eth_deposits_history ON billing_eth_deposits(user_uuid,confirmed_at DESC);

CREATE TABLE billing_eth_cursors (
    chain_id bigint NOT NULL,
    to_address text NOT NULL,
    block_number bigint NOT NULL DEFAULT -1,
    block_hash text NOT NULL DEFAULT '',
    started_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (chain_id,to_address)
);

CREATE TABLE billing_schedule (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    next_hour timestamptz,
    last_bonus_day date
);
INSERT INTO billing_schedule DEFAULT VALUES;
