use anyhow::{Context, Result};
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::identity::{UserRole, UserStatus};
use crate::use_cases::identity::login::{LoginAccount, LoginAccounts};
use crate::use_cases::identity::{AccountStatus, AgentAccounts};

#[derive(sqlx::FromRow)]
struct LoginRow {
    uuid: Uuid,
    hash_public_key: String,
    public_key: String,
}

impl From<LoginRow> for LoginAccount {
    fn from(row: LoginRow) -> Self {
        Self {
            uuid: row.uuid,
            hash_public_key: row.hash_public_key,
            public_key: row.public_key,
        }
    }
}

impl LoginAccounts for PostgresStore {
    async fn find_by_key_hash(&self, digest: &str) -> Result<Option<LoginAccount>> {
        let row = sqlx::query_as::<_, LoginRow>(
            "SELECT uuid, hash_public_key, public_key FROM users WHERE hash_public_key = $1",
        )
        .bind(digest)
        .fetch_optional(&self.pool)
        .await
        .context("Find a user by public key hash")?;
        Ok(row.map(Into::into))
    }

    async fn find_by_id(&self, uuid: Uuid) -> Result<Option<LoginAccount>> {
        let row = sqlx::query_as::<_, LoginRow>(
            "SELECT uuid, hash_public_key, public_key FROM users WHERE uuid = $1",
        )
        .bind(uuid)
        .fetch_optional(&self.pool)
        .await
        .context("Find a user for a login challenge")?;
        Ok(row.map(Into::into))
    }

    async fn token_lifetime(&self, uuid: Uuid) -> Result<Option<i32>> {
        sqlx::query_scalar(
            "SELECT pu_instance_user_auth_token_expiration FROM instance_settings
             WHERE uuid = $1 AND EXISTS (SELECT 1 FROM users WHERE uuid = $2 AND status = $3)",
        )
        .bind(Self::SETTINGS_UUID)
        .bind(uuid)
        .bind(UserStatus::Active.as_wire())
        .fetch_optional(&self.pool)
        .await
        .context("Read user token expiration")
    }
}

impl AgentAccounts for PostgresStore {
    async fn user_status(&self, uuid: Uuid) -> Result<Option<AccountStatus>> {
        let row: Option<(String, String, Option<String>)> =
            sqlx::query_as("SELECT role, status, language FROM users WHERE uuid = $1")
                .bind(uuid)
                .fetch_optional(&self.pool)
                .await
                .context("Read user session")?;
        row.map(|(role, status, language)| {
            Ok(AccountStatus {
                language: crate::entities::language::Language::from_code(language.as_deref()),
                role: UserRole::from_wire(&role).context("Invalid user role")?,
                status: UserStatus::from_wire(&status).context("Invalid user status")?,
            })
        })
        .transpose()
    }

    async fn unit_exists(&self, uuid: Uuid) -> Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM units WHERE uuid = $1)")
            .bind(uuid)
            .fetch_one(&self.pool)
            .await
            .context("Read Unit session")
    }
}
