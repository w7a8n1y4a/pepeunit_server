use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use serde_json::Value;
use sqlx::{Postgres, Transaction, types::Json};
use uuid::Uuid;

use crate::entities::{
    identity::UserStatus,
    notifications::{ActivityNotice, NotificationUnit},
    operations::{OperationKind, OperationStatus},
};
use crate::interface_adapters::outbound::postgres::PostgresStore;
use crate::use_cases::notifications::delivery::{
    NotificationDeliveries, NotificationDeliveryLimits, NotificationText, PendingBatch,
    PendingNotification, TelegramAlertLimits,
};

use super::SettingsRow;

#[derive(sqlx::FromRow)]
struct PendingRow {
    uuid: Uuid,
    kind: String,
    create_datetime: NaiveDateTime,
    data: Json<Value>,
    unit: Option<Json<NotificationUnit>>,
    is_read: bool,
    read_datetime: Option<NaiveDateTime>,
    status: String,
    language: Option<String>,
    telegram_chat_id: Option<String>,
    notification_settings_uuid: Uuid,
    user_uuid: Uuid,
    is_scheduled_alert_enable: bool,
    scheduled_notification_time: String,
    is_data_pipe_alert_enable: bool,
    is_telegram_alert_enable: bool,
}

pub struct LockedNotifications {
    transaction: Transaction<'static, Postgres>,
    items: Vec<PendingNotification>,
}

impl PostgresStore {
    pub async fn telegram_alert_limits(&self) -> Result<TelegramAlertLimits> {
        let (maximum_text, chat_interval, rate): (i32, f64, i32) = sqlx::query_as(
            "SELECT pu_notification_telegram_alert_text_limit,
                    pu_notification_telegram_user_interval_seconds, pu_notification_telegram_instance_rate
             FROM instance_settings WHERE uuid = $1",
        ).bind(Self::SETTINGS_UUID).fetch_one(&self.pool).await.context("Read Telegram alert rates")?;
        Ok(TelegramAlertLimits {
            maximum_text: maximum_text
                .try_into()
                .context("Invalid Telegram alert length")?,
            chat_interval: Duration::try_from_secs_f64(chat_interval)
                .context("Invalid Telegram per-chat interval")?,
            instance_interval: Duration::try_from_secs_f64(1.0 / f64::from(rate))
                .context("Invalid Telegram instance rate")?,
        })
    }
}

impl TryFrom<PendingRow> for PendingNotification {
    type Error = anyhow::Error;

    fn try_from(row: PendingRow) -> Result<Self> {
        let status =
            UserStatus::from_wire(&row.status).context("Invalid notification recipient status")?;
        let chat = row
            .telegram_chat_id
            .as_deref()
            .filter(|id| id.bytes().all(|byte| byte.is_ascii_digit()))
            .and_then(|id| id.parse::<u64>().ok())
            .filter(|id| *id != 0)
            .map(|id| id.to_string());
        let mut data = row.data.0;
        if row.kind == OperationKind::ExportAccount.as_wire()
            && let Some(key) = data.get("key").and_then(Value::as_str)
        {
            data = serde_json::json!({"status": OperationStatus::Success, "result": key});
        }
        Ok(Self {
            uuid: row.uuid,
            kind: row.kind,
            at: row.create_datetime,
            data,
            unit: row.unit.map(|unit| unit.0),
            is_read: row.is_read,
            read_at: row.read_datetime,
            status,
            language: crate::entities::language::Language::from_code(row.language.as_deref()),
            chat,
            settings: SettingsRow {
                uuid: row.notification_settings_uuid,
                user_uuid: row.user_uuid,
                is_scheduled_alert_enable: row.is_scheduled_alert_enable,
                scheduled_notification_time: row.scheduled_notification_time,
                is_data_pipe_alert_enable: row.is_data_pipe_alert_enable,
                is_telegram_alert_enable: row.is_telegram_alert_enable,
            }
            .into(),
        })
    }
}

impl NotificationDeliveries for PostgresStore {
    type Batch = LockedNotifications;

    async fn delivery_limits(&self) -> Result<NotificationDeliveryLimits> {
        let (batch, small_text, stream_maxlen): (i32, i32, i32) = sqlx::query_as(
            "SELECT pu_notification_data_pipe_alert_batch,
                    pu_notification_small_text_limit, pu_notification_stream_maxlen
             FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read notification delivery settings")?;
        Ok(NotificationDeliveryLimits {
            batch: i64::from(batch),
            small_text: usize::try_from(small_text).context("Invalid notification text limit")?,
            stream_maxlen: usize::try_from(stream_maxlen)
                .context("Invalid notification stream limit")?,
        })
    }

    async fn lock_pending(&self, limit: i64) -> Result<LockedNotifications> {
        let mut transaction = self.pool.begin().await?;
        let rows: Vec<PendingRow> = sqlx::query_as(
            "SELECT n.uuid, n.type AS kind, n.create_datetime, n.data, n.data->'unit' AS unit, n.is_read, n.read_datetime,
                    u.status, u.language, u.telegram_chat_id, s.uuid AS notification_settings_uuid, s.user_uuid,
                    s.is_scheduled_alert_enable, s.scheduled_notification_time,
                    s.is_data_pipe_alert_enable, s.is_telegram_alert_enable
             FROM notifications n
             JOIN users u ON u.uuid = n.user_uuid
             JOIN notification_settings s ON s.user_uuid = u.uuid
             WHERE NOT n.is_processed ORDER BY n.create_datetime
             LIMIT $1 FOR UPDATE OF n SKIP LOCKED",
        )
        .bind(limit)
        .fetch_all(&mut *transaction)
        .await
        .context("Claim pending notifications")?;
        let items = rows
            .into_iter()
            .map(PendingNotification::try_from)
            .collect::<Result<_>>()?;
        Ok(LockedNotifications { transaction, items })
    }

    async fn delete_old_alerts(&self, before: NaiveDateTime, limit: i64) -> Result<u64> {
        Ok(sqlx::query(
            "WITH expired AS (
                SELECT uuid FROM notifications WHERE type = $1 AND create_datetime < $2
                ORDER BY create_datetime LIMIT $3 FOR UPDATE SKIP LOCKED
             ) DELETE FROM notifications USING expired WHERE notifications.uuid = expired.uuid",
        )
        .bind(ActivityNotice::DataPipeAlert.as_wire())
        .bind(before)
        .bind(limit)
        .execute(&self.pool)
        .await
        .context("Delete expired DataPipe alerts")?
        .rows_affected())
    }
}

impl PendingBatch for LockedNotifications {
    fn items(&self) -> &[PendingNotification] {
        &self.items
    }

    async fn mark_processed(mut self, texts: Vec<(Uuid, Option<NotificationText>)>) -> Result<()> {
        let mut ids = Vec::with_capacity(texts.len());
        let mut small = Vec::with_capacity(texts.len());
        let mut tables = Vec::with_capacity(texts.len());
        let mut bodies = Vec::with_capacity(texts.len());
        for (uuid, text) in texts {
            ids.push(uuid);
            let (line, table, body) = text.map_or((None, None, None), |text| {
                (Some(text.small), Some(text.table), text.body)
            });
            small.push(line);
            tables.push(table);
            bodies.push(body);
        }
        sqlx::query(
            "UPDATE notifications n SET is_processed = true,
                small_text = COALESCE(rendered.small, n.small_text),
                table_text = COALESCE(rendered.table_text, n.table_text),
                big_text = CASE WHEN rendered.table_text IS NULL THEN n.big_text ELSE rendered.body END
             FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[])
                  AS rendered(uuid, small, table_text, body)
             WHERE n.uuid = rendered.uuid",
        ).bind(ids).bind(small).bind(tables).bind(bodies)
            .execute(&mut *self.transaction).await.context("Store rendered notification batch")?;
        self.transaction
            .commit()
            .await
            .context("Commit processed notifications")
    }
}
use std::time::Duration;
