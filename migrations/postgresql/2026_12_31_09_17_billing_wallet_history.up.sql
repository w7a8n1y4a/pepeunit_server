CREATE TABLE billing_eth_wallet_history (
    eth_address text NOT NULL CHECK (eth_address ~ '^0x[0-9a-f]{40}$'),
    user_uuid uuid NOT NULL REFERENCES users(uuid) ON DELETE CASCADE,
    bound_at timestamptz NOT NULL,
    replaced_at timestamptz NOT NULL CHECK (replaced_at > bound_at),
    PRIMARY KEY (eth_address, bound_at)
);
