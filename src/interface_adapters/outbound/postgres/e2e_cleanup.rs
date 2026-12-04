use anyhow::{Context, Result};
use sqlx::QueryBuilder;
use uuid::Uuid;

use super::{PostgresStore, users::UserRow};
use crate::entities::identity::accounts::UserProfile;
use crate::use_cases::operations::api_e2e_cleanup::E2eCleanupStore;

impl E2eCleanupStore for PostgresStore {
    async fn test_accounts(
        &self,
        prefix: &str,
        legacy_hash: Option<&str>,
        legacy_keys: &[&str],
    ) -> Result<Vec<UserProfile>> {
        let mut query = QueryBuilder::new("SELECT ");
        query
            .push(UserRow::COLUMNS)
            .push(" FROM users WHERE starts_with(login, ")
            .push_bind(prefix)
            .push(") OR strpos(login, ")
            .push_bind(legacy_hash)
            .push(") > 0 OR hash_public_key = ANY(")
            .push_bind(legacy_keys)
            .push(")");
        let rows = query
            .build_query_as::<UserRow>()
            .fetch_all(&self.pool)
            .await
            .context("Read API E2E account candidates")?;
        rows.into_iter().map(UserProfile::try_from).collect()
    }

    async fn owned_unit_history(&self, accounts: &[Uuid]) -> Result<(Vec<Uuid>, Vec<Uuid>)> {
        let rows: Vec<(Uuid, Option<Uuid>)> = sqlx::query_as(
            "SELECT u.uuid, io.uuid FROM units u LEFT JOIN units_io io ON io.unit_uuid = u.uuid
             WHERE u.creator_uuid = ANY($1) ORDER BY u.uuid",
        )
        .bind(accounts)
        .fetch_all(&self.pool)
        .await
        .context("Read test account Units and UnitIOs")?;
        let mut units: Vec<_> = rows.iter().map(|(unit, _)| *unit).collect();
        units.dedup();
        let topics = rows.into_iter().filter_map(|(_, topic)| topic).collect();
        Ok((units, topics))
    }

    async fn delete_owned_units(&self, accounts: &[Uuid], units: &[Uuid]) -> Result<()> {
        sqlx::query("DELETE FROM units WHERE creator_uuid = ANY($1) AND uuid = ANY($2)")
            .bind(accounts)
            .bind(units)
            .execute(&self.pool)
            .await
            .context("Remove test account Units")?;
        Ok(())
    }

    async fn owned_repositories(&self, account: Uuid) -> Result<Vec<Uuid>> {
        sqlx::query_scalar(
            "SELECT uuid FROM repo WHERE creator_uuid = $1 ORDER BY create_datetime DESC",
        )
        .bind(account)
        .fetch_all(&self.pool)
        .await
        .context("Read test account repositories")
    }

    async fn delete_test_account(&self, expected: &UserProfile) -> Result<()> {
        sqlx::query(
            "DELETE FROM users WHERE uuid = $1 AND hash_public_key = $2
             AND login IS NOT DISTINCT FROM $3 AND telegram_chat_id IS NOT DISTINCT FROM $4 AND role = $5",
        ).bind(expected.uuid).bind(&expected.hash_public_key).bind(expected.login.as_deref())
            .bind(expected.telegram_chat_id.as_deref()).bind(expected.role.as_wire()).execute(&self.pool).await.context("Remove API E2E account")?;
        Ok(())
    }

    async fn known_peers(&self) -> Result<Vec<(Uuid, String)>> {
        sqlx::query_as("SELECT uuid, url FROM peers ORDER BY create_datetime DESC")
            .fetch_all(&self.pool)
            .await
            .context("Read test peer candidates")
    }

    async fn delete_test_peer(&self, uuid: Uuid, url: &str) -> Result<()> {
        sqlx::query("DELETE FROM peers WHERE uuid = $1 AND url = $2")
            .bind(uuid)
            .bind(url)
            .execute(&self.pool)
            .await
            .context("Remove API E2E peer")?;
        Ok(())
    }
}
