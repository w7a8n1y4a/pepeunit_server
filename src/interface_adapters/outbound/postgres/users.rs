use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use sqlx::{Executor, Postgres, QueryBuilder};
use uuid::Uuid;

use super::PostgresStore;
use super::{icons::stage_icon, notifications::stage_notification_settings};
use crate::entities::identity::{UserRole, UserStatus, accounts::UserProfile, icons::IconContent};
use crate::entities::notifications::NotificationSettings;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::OwnerAccount;
use crate::use_cases::identity::accounts::{InstanceOwnerStore, UserFilter, UserProfiles};
use crate::use_cases::identity::registration::{
    AccessChange, AccountAccess, AccountRegistration, GrafanaAccounts, PublicIdentity, UserQuota,
};
use crate::use_cases::identity::telegram::{TelegramAccounts, TelegramRuntime, TelegramSettings};
use crate::use_cases::pagination::{Page, Paged, SortOrder};

impl OwnerAccount for PostgresStore {
    async fn owner_uuid(&self) -> Result<Option<Uuid>> {
        sqlx::query_scalar("SELECT uuid FROM users WHERE role = $1 AND status <> $2 LIMIT 1")
            .bind(UserRole::Owner.as_wire())
            .bind(UserStatus::Blocked.as_wire())
            .fetch_optional(&self.pool)
            .await
            .context("Find instance Owner")
    }
}

impl InstanceOwnerStore for PostgresStore {
    async fn set_owner(&self, uuid: Uuid) -> Result<Option<UserProfile>> {
        const OWNER_ASSIGNMENT_LOCK: i64 = i64::from_be_bytes(*b"pepeownr");
        let mut transaction = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(OWNER_ASSIGNMENT_LOCK)
            .execute(&mut *transaction)
            .await
            .context("Serialize Owner assignment")?;
        sqlx::query("UPDATE users SET role = $1 WHERE role = $2 AND uuid <> $3")
            .bind(UserRole::User.as_wire())
            .bind(UserRole::Owner.as_wire())
            .bind(uuid)
            .execute(&mut *transaction)
            .await
            .context("Demote the previous instance Owner")?;
        let promoted = sqlx::query("UPDATE users SET role = $1 WHERE uuid = $2")
            .bind(UserRole::Owner.as_wire())
            .bind(uuid)
            .execute(&mut *transaction)
            .await
            .context("Promote the selected instance Owner")?;
        if promoted.rows_affected() == 0 {
            transaction.rollback().await?;
            return Ok(None);
        }
        let owner = UserRow::get(&mut *transaction, uuid, false).await?;
        transaction.commit().await?;
        Ok(owner)
    }
}

#[derive(sqlx::FromRow)]
pub(super) struct UserRow {
    uuid: Uuid,
    icon_uuid: Uuid,
    role: String,
    status: String,
    login: Option<String>,
    telegram_chat_id: Option<String>,
    public_key: String,
    hash_public_key: String,
    grafana_org_name: Uuid,
    grafana_org_id: Option<String>,
    create_datetime: NaiveDateTime,
}

impl TryFrom<UserRow> for UserProfile {
    type Error = anyhow::Error;

    fn try_from(row: UserRow) -> Result<Self> {
        Ok(Self {
            uuid: row.uuid,
            icon_uuid: row.icon_uuid,
            role: UserRole::from_wire(&row.role).context("Invalid user role")?,
            status: UserStatus::from_wire(&row.status).context("Invalid user status")?,
            login: row.login,
            telegram_chat_id: row.telegram_chat_id,
            public_key: row.public_key,
            hash_public_key: row.hash_public_key,
            grafana_org_name: row.grafana_org_name,
            grafana_org_id: row.grafana_org_id,
            create_datetime: row.create_datetime,
        })
    }
}

impl UserRow {
    pub(super) const COLUMNS: &str = "uuid, icon_uuid, role, status, login, telegram_chat_id,
         public_key, hash_public_key, grafana_org_name, grafana_org_id, create_datetime";

    pub(super) async fn get<'e>(
        executor: impl Executor<'e, Database = Postgres>,
        uuid: Uuid,
        lock: bool,
    ) -> Result<Option<UserProfile>> {
        let mut query = QueryBuilder::new("SELECT ");
        query
            .push(Self::COLUMNS)
            .push(" FROM users WHERE uuid = ")
            .push_bind(uuid);
        if lock {
            query.push(" FOR UPDATE");
        }
        let row = query
            .build_query_as::<Self>()
            .fetch_optional(executor)
            .await
            .context("Read user profile")?;
        row.map(UserProfile::try_from).transpose()
    }
}

impl UserProfiles for PostgresStore {
    async fn find(&self, uuid: Uuid) -> Result<Option<UserProfile>> {
        UserRow::get(&self.pool, uuid, false).await
    }

    async fn list(&self, filters: &UserFilter, page: Page) -> Result<Paged<UserProfile>> {
        let search: Vec<_> = filters
            .search
            .split_whitespace()
            .map(|word| format!("%{word}%"))
            .collect();
        let ascending = filters.order == SortOrder::Ascending;
        let mut transaction = self.read_snapshot().await?;
        let total_count = sqlx::query_scalar(
            "SELECT count(*) FROM users
             WHERE (cardinality($1::uuid[]) = 0 OR uuid = ANY($1))
                AND role = ANY($2::text[]) AND status = ANY($3::text[])
                AND NOT EXISTS (
                    SELECT 1 FROM unnest($4::text[]) AS term(pattern)
                    WHERE (login ILIKE term.pattern OR hash_public_key ILIKE term.pattern) IS NOT TRUE
                )",
        )
            .bind(&filters.uuids)
            .bind(&filters.roles)
            .bind(&filters.statuses)
            .bind(&search)
            .fetch_one(&mut *transaction)
            .await
            .context("Count filtered users")?;
        let rows: Vec<UserRow> = sqlx::query_as(
            "SELECT uuid, icon_uuid, role, status, login, telegram_chat_id, public_key, hash_public_key,
                    grafana_org_name, grafana_org_id, create_datetime
             FROM users
             WHERE (cardinality($1::uuid[]) = 0 OR uuid = ANY($1))
                AND role = ANY($2::text[]) AND status = ANY($3::text[])
                AND NOT EXISTS (
                    SELECT 1 FROM unnest($4::text[]) AS term(pattern)
                    WHERE (login ILIKE term.pattern OR hash_public_key ILIKE term.pattern) IS NOT TRUE
                )
             ORDER BY CASE WHEN $5::boolean THEN create_datetime END ASC,
                      CASE WHEN NOT $5::boolean THEN create_datetime END DESC
             OFFSET $6 LIMIT $7",
        )
            .bind(&filters.uuids)
            .bind(&filters.roles)
            .bind(&filters.statuses)
            .bind(&search)
            .bind(ascending)
            .bind(page.offset)
            .bind(page.limit)
            .fetch_all(&mut *transaction)
            .await
            .context("List user profiles")?;
        transaction.commit().await?;
        let items = rows
            .into_iter()
            .map(UserProfile::try_from)
            .collect::<Result<_>>()?;
        Ok(Paged { total_count, items })
    }

    async fn put_login(&self, uuid: Uuid, login: &str) -> Result<Option<UserProfile>> {
        let row: Option<UserRow> = sqlx::query_as(
            "UPDATE users SET login = $2 WHERE uuid = $1
             RETURNING uuid, icon_uuid, role, status, login, telegram_chat_id, public_key, hash_public_key,
                       grafana_org_name, grafana_org_id, create_datetime",
        )
        .bind(uuid)
        .bind(login)
        .fetch_optional(&self.pool)
        .await
        .context("Change user login")?;
        row.map(UserProfile::try_from).transpose()
    }
}

impl AccountRegistration for PostgresStore {
    async fn quota(&self) -> Result<UserQuota> {
        let (count, limit) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM users), pu_instance_user_max_count FROM instance_settings WHERE uuid = $1",
        ).bind(Self::SETTINGS_UUID).fetch_one(&self.pool).await.context("Read registration quota")?;
        Ok(UserQuota { count, limit })
    }

    async fn register(
        &self,
        key: PublicIdentity,
        icon: IconContent,
        at: NaiveDateTime,
    ) -> Result<UserProfile, ApplicationError> {
        let mut transaction = self.pool.begin().await.context("Begin user registration")?;
        let limit = sqlx::query_scalar(
            "SELECT pu_instance_user_max_count FROM instance_settings WHERE uuid = $1 FOR UPDATE",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&mut *transaction)
        .await
        .context("Lock registration quota")?;
        let count = sqlx::query_scalar("SELECT count(*) FROM users")
            .fetch_one(&mut *transaction)
            .await
            .context("Count registered users")?;
        UserQuota { count, limit }.check()?;
        let icon = stage_icon(&mut transaction, icon, at).await?;
        let profile = UserProfile::registered(key.key, key.digest, icon.uuid, at);
        let write = sqlx::query(
            "INSERT INTO users (uuid, icon_uuid, role, status, public_key, hash_public_key, grafana_org_name, create_datetime)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(profile.uuid)
        .bind(profile.icon_uuid)
        .bind(profile.role.as_wire())
        .bind(profile.status.as_wire())
        .bind(&profile.public_key)
        .bind(&profile.hash_public_key)
        .bind(profile.grafana_org_name)
        .bind(profile.create_datetime)
        .execute(&mut *transaction)
        .await;
        match write {
            Err(sqlx::Error::Database(error))
                if matches!(
                    error.constraint(),
                    Some("users_hash_public_key_key" | "users_public_key_key")
                ) =>
            {
                return Err(Fault::user_invalid(
                    ErrorCode::UserPublicKeyNotUnique,
                    "Public key is not unique",
                )
                .into());
            }
            result => result.context("Create the user")?,
        };
        stage_notification_settings(
            &mut transaction,
            NotificationSettings::for_user(profile.uuid),
        )
        .await?;
        transaction
            .commit()
            .await
            .context("Commit user registration")?;
        Ok(profile)
    }
}

impl AccountAccess for PostgresStore {
    async fn set_access(&self, user: Uuid, change: AccessChange) -> Result<Option<UserProfile>> {
        let (role, status) = match change {
            AccessChange::Role(role) => (Some(role.as_wire()), None),
            AccessChange::Status(status) => (None, Some(status.as_wire())),
        };
        let mut query = QueryBuilder::new("UPDATE users SET role = COALESCE(");
        query
            .push_bind(role)
            .push(", role), status = COALESCE(")
            .push_bind(status)
            .push(", status) WHERE uuid = ")
            .push_bind(user)
            .push(" RETURNING ")
            .push(UserRow::COLUMNS);
        let row = query
            .build_query_as::<UserRow>()
            .fetch_optional(&self.pool)
            .await
            .context("Change user role or status")?;
        row.map(UserProfile::try_from).transpose()
    }
}

impl GrafanaAccounts for PostgresStore {
    async fn grafana_enabled(&self) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT pu_ff_grafana_integration_enable FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read Grafana feature flag")
    }

    async fn set_org_id(&self, user: Uuid, org_id: &str) -> Result<Option<UserProfile>> {
        let mut query = QueryBuilder::new("UPDATE users SET grafana_org_id = ");
        query
            .push_bind(org_id)
            .push(" WHERE uuid = ")
            .push_bind(user)
            .push(" RETURNING ")
            .push(UserRow::COLUMNS);
        let row = query
            .build_query_as::<UserRow>()
            .fetch_optional(&self.pool)
            .await
            .context("Store user Grafana organization")?;
        row.map(UserProfile::try_from).transpose()
    }
}

impl TelegramRuntime for PostgresStore {
    async fn telegram_settings(&self) -> Result<TelegramSettings> {
        let (enabled, link, token, proxy, dashboards, notifications, mode, items_per_page, header_length, commit_length, alert_length):
            (bool, String, String, String, bool, bool, String, i32, i32, i32, i32) = sqlx::query_as(
            "SELECT pu_ff_telegram_bot_enable, pu_telegram_bot_link, pu_telegram_token, pu_telegram_proxy_url,
                    pu_ff_grafana_integration_enable, pu_ff_notification_enable, pu_telegram_bot_mode,
                    pu_telegram_items_per_page, pu_telegram_header_entity_length, pu_telegram_git_hash_length,
                    pu_notification_telegram_alert_text_limit
             FROM instance_settings WHERE uuid = $1",
        ).bind(Self::SETTINGS_UUID).fetch_one(&self.pool).await.context("Read Telegram settings")?;
        Ok(TelegramSettings {
            enabled,
            link,
            token,
            proxy,
            dashboards,
            notifications,
            mode: mode.parse().context("Invalid stored Telegram mode")?,
            items_per_page,
            entity_header_chars: header_length
                .try_into()
                .context("Invalid Telegram title length")?,
            commit_chars: commit_length
                .try_into()
                .context("Invalid Telegram Git hash length")?,
            alert_text_limit: alert_length
                .try_into()
                .context("Invalid Telegram alert length")?,
        })
    }
}

impl TelegramAccounts for PostgresStore {
    async fn account_by_chat(&self, chat: &str) -> Result<Option<UserProfile>> {
        let mut query = QueryBuilder::new("SELECT ");
        query
            .push(UserRow::COLUMNS)
            .push(" FROM users WHERE telegram_chat_id = ")
            .push_bind(chat);
        let row = query
            .build_query_as::<UserRow>()
            .fetch_optional(&self.pool)
            .await
            .context("Find user by Telegram chat")?;
        row.map(UserProfile::try_from).transpose()
    }

    async fn bind_chat(
        &self,
        user: Uuid,
        chat: &str,
    ) -> Result<Option<UserProfile>, ApplicationError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .context("Begin Telegram account verification")?;
        let Some(mut account) = UserRow::get(&mut *transaction, user, true).await? else {
            return Ok(None);
        };
        if account.status == UserStatus::Blocked {
            return Err(Fault::forbidden(ErrorCode::AccessUserBlocked, "User is blocked").into());
        }
        let write = sqlx::query("UPDATE users SET telegram_chat_id = $2 WHERE uuid = $1")
            .bind(user)
            .bind(chat)
            .execute(&mut *transaction)
            .await;
        match write {
            Err(sqlx::Error::Database(error))
                if error.constraint() == Some("users_telegram_chat_id_key") =>
            {
                return Err(Fault::user_invalid(
                    ErrorCode::UserTelegramAlreadyLinked,
                    "This Telegram account is already linked",
                )
                .into());
            }
            result => result.context("Connect Telegram chat to account")?,
        };
        transaction
            .commit()
            .await
            .context("Commit Telegram account verification")?;
        account.telegram_chat_id = Some(chat.to_owned());
        Ok(Some(account))
    }
}
