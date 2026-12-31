use std::time::Duration;

use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use sqlx::{Postgres, QueryBuilder, Transaction, types::Json};
use uuid::Uuid;

use super::{PostgresStore, listing::append_page};
use crate::entities::notifications::{
    NotificationContext, NotificationKind, NotificationMessage, NotificationSettings,
    NotificationUnit,
};
use crate::use_cases::notifications::{ChangePreferences, NotificationFilter, NotificationInbox};
use crate::use_cases::pagination::{Page, Paged};
use crate::use_cases::repositories::GitRuntime;

#[derive(sqlx::FromRow)]
struct MessageRow {
    uuid: Uuid,
    user_uuid: Uuid,
    create_datetime: NaiveDateTime,
    kind: String,
    unit: Option<Json<NotificationUnit>>,
    context_data: Option<Json<serde_json::Value>>,
    small_text: String,
    table_text: String,
    big_text: Option<String>,
    is_read: bool,
    read_datetime: Option<NaiveDateTime>,
}

#[derive(sqlx::FromRow)]
struct SettingsRow {
    uuid: Uuid,
    user_uuid: Uuid,
    is_scheduled_alert_enable: bool,
    scheduled_notification_time: String,
    is_data_pipe_alert_enable: bool,
    is_telegram_alert_enable: bool,
}

impl MessageRow {
    const COLUMNS: &str = "uuid, user_uuid, create_datetime, type AS kind, small_text, table_text,
        big_text, is_read, read_datetime, data->'unit' AS unit,
        CASE WHEN type IN ('FederationLink', 'FederationKeyMismatch', 'ScanPeer', 'UpdateRepo') THEN data END AS context_data";

    fn where_visible(query: &mut QueryBuilder<Postgres>, filter: Option<&NotificationFilter>) {
        let kinds: Vec<_> = NotificationKind::wire_names()
            .filter(|kind| filter.is_none_or(|f| f.kinds.iter().any(|name| name == kind)))
            .collect();
        query
            .push(" WHERE is_processed AND table_text IS NOT NULL AND type = ANY(")
            .push_bind(kinds)
            .push(")");
    }

    fn filter_list(query: &mut QueryBuilder<Postgres>, user: Uuid, filter: &NotificationFilter) {
        Self::where_visible(query, Some(filter));
        query.push(" AND user_uuid = ").push_bind(user);
        if let Some(is_read) = filter.is_read {
            query.push(" AND is_read = ").push_bind(is_read);
        }
    }
}

impl TryFrom<MessageRow> for NotificationMessage {
    type Error = anyhow::Error;

    fn try_from(row: MessageRow) -> Result<Self> {
        let kind = NotificationKind::from_wire(&row.kind).context("Decode notification type")?;
        Ok(Self {
            uuid: row.uuid,
            user_uuid: row.user_uuid,
            create_datetime: row.create_datetime,
            kind,
            data: row
                .context_data
                .and_then(|data| NotificationContext::from_payload(kind, &data)),
            unit: row.unit.map(|unit| unit.0),
            small_text: row.small_text,
            table_text: row.table_text,
            big_text: row.big_text,
            is_read: row.is_read,
            read_datetime: row.read_datetime,
        })
    }
}

impl From<SettingsRow> for NotificationSettings {
    fn from(row: SettingsRow) -> Self {
        Self {
            uuid: row.uuid,
            user_uuid: row.user_uuid,
            is_scheduled_alert_enable: row.is_scheduled_alert_enable,
            scheduled_notification_time: row.scheduled_notification_time,
            is_data_pipe_alert_enable: row.is_data_pipe_alert_enable,
            is_telegram_alert_enable: row.is_telegram_alert_enable,
        }
    }
}

impl NotificationInbox for PostgresStore {
    async fn notification_stream_timeout(&self) -> Result<Duration> {
        Ok(Duration::try_from_secs_f64(self.http_timeout().await?)?)
    }

    async fn message(&self, uuid: Uuid) -> Result<Option<NotificationMessage>> {
        let mut query = QueryBuilder::new("SELECT ");
        query.push(MessageRow::COLUMNS).push(" FROM notifications");
        MessageRow::where_visible(&mut query, None);
        query.push(" AND uuid = ").push_bind(uuid);
        let row: Option<MessageRow> = query
            .build_query_as()
            .fetch_optional(&self.pool)
            .await
            .context("Read notification")?;
        row.map(NotificationMessage::try_from).transpose()
    }

    async fn messages(
        &self,
        user: Uuid,
        filter: NotificationFilter,
        page: Page,
    ) -> Result<Paged<NotificationMessage>> {
        let mut transaction = self.read_snapshot().await?;
        let mut count = QueryBuilder::new("SELECT count(*) FROM notifications");
        MessageRow::filter_list(&mut count, user, &filter);
        let total_count = count
            .build_query_scalar()
            .fetch_one(&mut *transaction)
            .await
            .context("Count notifications")?;
        let mut rows = QueryBuilder::new("SELECT ");
        rows.push(MessageRow::COLUMNS).push(" FROM notifications");
        MessageRow::filter_list(&mut rows, user, &filter);
        rows.push(" ORDER BY create_datetime DESC");
        append_page(&mut rows, page);
        let rows = rows
            .build_query_as::<MessageRow>()
            .fetch_all(&mut *transaction)
            .await
            .context("List notifications")?;
        transaction.commit().await?;
        let items = rows
            .into_iter()
            .map(NotificationMessage::try_from)
            .collect::<Result<_>>()?;
        Ok(Paged { total_count, items })
    }

    async fn mark_read(
        &self,
        uuid: Uuid,
        time: NaiveDateTime,
    ) -> Result<Option<NotificationMessage>> {
        let mut query = QueryBuilder::new(
            "UPDATE notifications SET read_datetime = CASE WHEN is_read THEN read_datetime ELSE ",
        );
        query.push_bind(time).push(" END, is_read = true");
        MessageRow::where_visible(&mut query, None);
        query
            .push(" AND uuid = ")
            .push_bind(uuid)
            .push(" RETURNING ")
            .push(MessageRow::COLUMNS);
        let row = query
            .build_query_as::<MessageRow>()
            .fetch_optional(&self.pool)
            .await
            .context("Mark notification as read")?;
        row.map(NotificationMessage::try_from).transpose()
    }

    async fn mark_all_read(&self, user: Uuid, time: NaiveDateTime) -> Result<u64> {
        let mut query =
            QueryBuilder::new("UPDATE notifications SET is_read = true, read_datetime = ");
        query.push_bind(time);
        MessageRow::where_visible(&mut query, None);
        query
            .push(" AND NOT is_read AND user_uuid = ")
            .push_bind(user);
        Ok(query
            .build()
            .execute(&self.pool)
            .await
            .context("Mark visible notifications as read")?
            .rows_affected())
    }

    async fn notification_settings(&self, user: Uuid) -> Result<NotificationSettings> {
        let mut transaction = self.pool.begin().await?;
        let existing: Option<SettingsRow> = sqlx::query_as(
            "SELECT uuid, user_uuid, is_scheduled_alert_enable, scheduled_notification_time,
                    is_data_pipe_alert_enable, is_telegram_alert_enable
             FROM notification_settings WHERE user_uuid = $1",
        )
        .bind(user)
        .fetch_optional(&mut *transaction)
        .await
        .context("Read notification settings")?;
        if let Some(row) = existing {
            transaction.commit().await?;
            return Ok(row.into());
        }
        stage_notification_settings(&mut transaction, NotificationSettings::for_user(user)).await?;
        let row: SettingsRow = sqlx::query_as(
            "SELECT uuid, user_uuid, is_scheduled_alert_enable, scheduled_notification_time,
                    is_data_pipe_alert_enable, is_telegram_alert_enable
             FROM notification_settings WHERE user_uuid = $1",
        )
        .bind(user)
        .fetch_one(&mut *transaction)
        .await
        .context("Read default notification settings")?;
        transaction.commit().await?;
        Ok(row.into())
    }

    async fn change_notification_settings(
        &self,
        user: Uuid,
        change: ChangePreferences,
    ) -> Result<NotificationSettings> {
        let mut transaction = self.pool.begin().await?;
        stage_notification_settings(&mut transaction, NotificationSettings::for_user(user)).await?;
        let row: SettingsRow = sqlx::query_as(
            "UPDATE notification_settings
             SET is_scheduled_alert_enable = COALESCE($2, is_scheduled_alert_enable),
                 scheduled_notification_time = COALESCE($3, scheduled_notification_time),
                 is_data_pipe_alert_enable = COALESCE($4, is_data_pipe_alert_enable),
                 is_telegram_alert_enable = COALESCE($5, is_telegram_alert_enable)
             WHERE user_uuid = $1
             RETURNING uuid, user_uuid, is_scheduled_alert_enable, scheduled_notification_time,
                       is_data_pipe_alert_enable, is_telegram_alert_enable",
        )
        .bind(user)
        .bind(change.is_scheduled_alert_enable)
        .bind(change.scheduled_notification_time)
        .bind(change.is_data_pipe_alert_enable)
        .bind(change.is_telegram_alert_enable)
        .fetch_one(&mut *transaction)
        .await
        .context("Change notification preferences")?;
        transaction.commit().await?;
        Ok(row.into())
    }
}

pub(super) async fn stage_notification_settings(
    transaction: &mut Transaction<'_, Postgres>,
    settings: NotificationSettings,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO notification_settings (uuid, user_uuid, is_scheduled_alert_enable,
                scheduled_notification_time, is_data_pipe_alert_enable, is_telegram_alert_enable)
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (user_uuid) DO NOTHING",
    )
    .bind(settings.uuid)
    .bind(settings.user_uuid)
    .bind(settings.is_scheduled_alert_enable)
    .bind(settings.scheduled_notification_time)
    .bind(settings.is_data_pipe_alert_enable)
    .bind(settings.is_telegram_alert_enable)
    .execute(&mut **transaction)
    .await
    .context("Create notification preferences")?;
    Ok(())
}
mod delivery;
mod reports;
