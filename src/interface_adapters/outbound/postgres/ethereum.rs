use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::{
    ethereum::{BlockRef, DepositBlock, DepositScan, MAINNET},
    identity::UserStatus,
};
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::ethereum::{DepositLedger, WalletAccount, WalletAccounts};

impl WalletAccounts for PostgresStore {
    type ChallengeGuard = sqlx::Transaction<'static, sqlx::Postgres>;

    async fn wallet_account(
        &self,
        user: Uuid,
    ) -> Result<(Option<WalletAccount>, Self::ChallengeGuard), ApplicationError> {
        let mut tx = self.billing_write().await?;
        let row = sqlx::query_as::<_, (String, Option<String>, Option<DateTime<Utc>>)>(
            "SELECT hash_public_key, eth_address, eth_bound_at FROM users
             WHERE uuid = $1 AND status = $2",
        )
        .bind(user)
        .bind(UserStatus::Active.as_wire())
        .fetch_optional(&mut *tx)
        .await
        .context("Read account and current wallet")?;
        Ok((
            row.map(|(hash, address, bound_at)| WalletAccount {
                hash,
                address,
                bound_at,
            }),
            tx,
        ))
    }

    async fn bind_wallet(
        &self,
        user: Uuid,
        account: &WalletAccount,
        address: &str,
    ) -> Result<Option<DateTime<Utc>>, ApplicationError> {
        let mut tx = self.billing_write().await?;
        let binding = sqlx::query_scalar(
            "UPDATE users SET eth_address = $3, eth_bound_at = clock_timestamp()
             WHERE uuid = $1 AND hash_public_key = $2 AND status = $4
               AND eth_address IS NOT DISTINCT FROM $5 AND eth_bound_at IS NOT DISTINCT FROM $6
               AND NOT EXISTS (SELECT 1 FROM users WHERE eth_address = $3)
             RETURNING eth_bound_at",
        )
        .bind(user)
        .bind(&account.hash)
        .bind(address)
        .bind(UserStatus::Active.as_wire())
        .bind(&account.address)
        .bind(account.bound_at)
        .fetch_optional(&mut *tx)
        .await;
        let bound_at = match binding {
            Err(sqlx::Error::Database(error)) if error.is_unique_violation() => return Ok(None),
            other => other.context("Link an Ethereum wallet")?,
        };
        if let (Some(previous), Some(start), Some(end)) =
            (&account.address, account.bound_at, bound_at)
        {
            sqlx::query(
                "INSERT INTO billing_eth_wallet_history (eth_address, user_uuid, bound_at, replaced_at)
                 VALUES ($1, $2, $3, $4)",
            )
            .bind(previous)
            .bind(user)
            .bind(start)
            .bind(end)
            .execute(&mut *tx)
            .await
            .context("Archive previous wallet binding")?;
        }
        tx.commit().await.context("Commit wallet binding")?;
        Ok(bound_at)
    }
}

#[derive(sqlx::FromRow)]
struct ScanRow {
    to_address: String,
    endpoints: Vec<String>,
    started_at: DateTime<Utc>,
    block_number: i64,
    block_hash: String,
}

impl DepositLedger for PostgresStore {
    async fn scan_settings(&self) -> Result<Option<DepositScan>> {
        let row: Option<ScanRow> = sqlx::query_as(
            "SELECT c.to_address, s.pu_billing_eth_rpc_urls AS endpoints,
                    c.started_at, c.block_number, c.block_hash
             FROM instance_settings s JOIN billing_eth_cursors c
               ON c.chain_id = $1 AND c.to_address = s.pu_billing_eth_address
             WHERE s.uuid = $2 AND s.pu_ff_billing_enable",
        )
        .bind(MAINNET)
        .bind(Self::SETTINGS_UUID)
        .fetch_optional(&self.pool)
        .await
        .context("Read the Ethereum cursor")?;
        Ok(row.map(|row| DepositScan {
            address: row.to_address,
            endpoints: row.endpoints,
            started_at: row.started_at,
            cursor: (row.block_number >= 0).then_some(BlockRef {
                number: row.block_number,
                hash: row.block_hash,
            }),
        }))
    }

    async fn save_block(&self, scan: &DepositScan, block: &DepositBlock) -> Result<()> {
        let address = &scan.address;
        let cursor = scan.cursor.as_ref();
        let mut tx = self.pool.begin().await?;
        let advanced = sqlx::query(
            "UPDATE billing_eth_cursors
             SET block_number = $3, block_hash = $4
             WHERE chain_id = $1 AND to_address = $2 AND block_number = $5 AND block_hash = $6
               AND EXISTS (SELECT 1 FROM instance_settings
                           WHERE uuid = $7 AND pu_billing_eth_address = $2 AND pu_ff_billing_enable
                             AND pu_billing_eth_rpc_urls = $8)",
        )
        .bind(MAINNET)
        .bind(address)
        .bind(block.block.number)
        .bind(&block.block.hash)
        .bind(cursor.map_or(-1, |c| c.number))
        .bind(cursor.map_or("", |c| c.hash.as_str()))
        .bind(Self::SETTINGS_UUID)
        .bind(&scan.endpoints)
        .execute(&mut *tx)
        .await?;
        ensure!(
            advanced.rows_affected() == 1,
            "The Ethereum scan changed concurrently"
        );
        for transfer in &block.transfers {
            sqlx::query(
                "INSERT INTO billing_eth_deposits (
                    chain_id, tx_hash, block_number, block_hash, from_address, to_address,
                    amount_wei, confirmed_at, user_uuid
                 ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7::text::numeric, $8,
                    (SELECT uuid FROM users WHERE eth_address = $5 AND eth_bound_at <= $8
                     UNION ALL
                     SELECT user_uuid FROM billing_eth_wallet_history
                     WHERE eth_address = $5 AND bound_at <= $8 AND replaced_at > $8)
                 ) ON CONFLICT (chain_id, tx_hash) DO NOTHING",
            )
            .bind(MAINNET)
            .bind(&transfer.tx_hash)
            .bind(block.block.number)
            .bind(&block.block.hash)
            .bind(&transfer.from_address)
            .bind(address)
            .bind(transfer.amount_wei.to_str_radix(10))
            .bind(block.timestamp)
            .execute(&mut *tx)
            .await
            .context("Record a finalized Ethereum deposit")?;
        }
        tx.commit().await?;
        if !block.transfers.is_empty() {
            self.billing_changed().await;
        }
        Ok(())
    }
}
