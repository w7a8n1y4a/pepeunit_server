ALTER TABLE users DROP CONSTRAINT users_bonus_balance_wei_check,
    ADD CONSTRAINT users_bonus_balance_wei_check CHECK (bonus_balance_wei >= 0 AND scale(bonus_balance_wei) = 0);
DROP INDEX billing_eth_deposits_sender;
DROP TABLE billing_bonus_adjustments;
