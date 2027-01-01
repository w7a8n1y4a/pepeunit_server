ALTER TABLE users DROP CONSTRAINT users_bonus_balance_wei_check,
    ADD CONSTRAINT users_bonus_balance_wei_check CHECK (scale(bonus_balance_wei) = 0);

CREATE TABLE billing_bonus_adjustments (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_uuid uuid NOT NULL REFERENCES users(uuid) ON DELETE CASCADE,
    adjusted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    amount_wei numeric(78,0) NOT NULL CHECK (amount_wei <> 0)
);
CREATE INDEX billing_bonus_adjustments_user ON billing_bonus_adjustments(user_uuid,adjusted_at DESC);
CREATE INDEX billing_eth_deposits_sender ON billing_eth_deposits(from_address,confirmed_at DESC);
