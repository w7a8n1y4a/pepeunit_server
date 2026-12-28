use std::{future::Future, time::Duration};

use anyhow::Result;
use chrono::{NaiveDateTime, TimeDelta, Utc};
use serde_json::Value;
use uuid::Uuid;

use crate::entities::{
    account_migration::AccountArchive,
    identity::UserStatus,
    language::Language,
    notifications::{
        NotificationContext, NotificationKind, NotificationMessage, NotificationSettings,
        NotificationUnit,
    },
    operations::{OperationKind, OperationStatus},
};

pub struct NotificationText {
    pub small: String,
    pub table: String,
    pub body: Option<String>,
    pub telegram: Option<String>,
}

pub struct PendingNotification {
    pub uuid: Uuid,
    pub kind: String,
    pub at: NaiveDateTime,
    pub data: Value,
    pub unit: Option<NotificationUnit>,
    pub is_read: bool,
    pub read_at: Option<NaiveDateTime>,
    pub settings: NotificationSettings,
    pub status: UserStatus,
    pub language: Language,
    pub chat: Option<String>,
}

pub struct NotificationDeliveryLimits {
    pub batch: i64,
    pub small_text: usize,
    pub stream_maxlen: usize,
}

pub struct TelegramAlertLimits {
    pub maximum_text: usize,
    pub chat_interval: Duration,
    pub instance_interval: Duration,
}

pub trait PendingBatch: Send + Sync {
    fn items(&self) -> &[PendingNotification];
    fn mark_processed(
        self,
        texts: Vec<(Uuid, Option<NotificationText>)>,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub trait NotificationDeliveries: Send + Sync {
    type Batch: PendingBatch;

    fn delivery_limits(&self) -> impl Future<Output = Result<NotificationDeliveryLimits>> + Send;
    fn lock_pending(&self, limit: i64) -> impl Future<Output = Result<Self::Batch>> + Send;
    fn delete_old_alerts(
        &self,
        before: NaiveDateTime,
        limit: i64,
    ) -> impl Future<Output = Result<u64>> + Send;
}

pub trait NotificationRenderer: Send + Sync {
    fn render(
        &self,
        language: Language,
        notification: NotificationKind,
        payload: &Value,
        limit: usize,
    ) -> Result<NotificationText>;
}

pub trait NotificationPublisher: Send + Sync {
    fn publish(
        &self,
        notifications: Vec<NotificationMessage>,
        maxlen: usize,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub enum TelegramAlertText {
    Message(String),
    Table(String),
    ExportKey(Language, String),
}

pub trait TelegramAlerts: Send + Sync {
    fn enqueue(&self, chat: String, line: TelegramAlertText) -> impl Future<Output = ()> + Send;
}

pub struct DeliverPendingNotifications<R, N, P, T> {
    pub store: R,
    pub renderer: N,
    pub publisher: P,
    pub telegram: T,
}

pub struct DeleteExpiredDataPipeAlerts<R>(pub R);

impl<
    R: NotificationDeliveries,
    N: NotificationRenderer,
    P: NotificationPublisher,
    T: TelegramAlerts,
> DeliverPendingNotifications<R, N, P, T>
{
    pub async fn execute(&self) -> Result<bool> {
        let limits = self.store.delivery_limits().await?;
        let batch = self.store.lock_pending(limits.batch).await?;
        let pending = batch.items();
        let is_full = pending.len() as i64 >= limits.batch;
        if pending.is_empty() {
            return Ok(false);
        }
        let mut rendered = Vec::with_capacity(pending.len());
        let mut ready = Vec::new();
        let mut telegram = Vec::new();
        for notice in pending {
            let content = self.render(notice, limits.small_text);
            if let Some((kind, text)) = content.as_ref()
                && notice.status != UserStatus::Blocked
                && notice.settings.allows(*kind)
            {
                ready.push(notice.message(*kind, text));
                if let Some(chat) = notice
                    .chat
                    .as_ref()
                    .filter(|_| notice.settings.is_telegram_alert_enable)
                {
                    let line = match (kind, notice.data["result"].as_str()) {
                        (NotificationKind::Operation(OperationKind::ExportAccount), Some(key))
                            if notice.data["status"] == OperationStatus::Success.as_wire() =>
                        {
                            TelegramAlertText::ExportKey(notice.language, key.to_owned())
                        }
                        (NotificationKind::Operation(OperationKind::ImportAccount), _) => {
                            TelegramAlertText::Table(text.table.clone())
                        }
                        _ => TelegramAlertText::Message(
                            text.telegram.as_ref().unwrap_or(&text.small).clone(),
                        ),
                    };
                    telegram.push((chat.clone(), line));
                }
            }
            rendered.push((notice.uuid, content.map(|(_, text)| text)));
        }
        batch.mark_processed(rendered).await?;
        if !ready.is_empty()
            && let Err(error) = self.publisher.publish(ready, limits.stream_maxlen).await
        {
            tracing::error!(%error, "Cannot publish processed notifications");
        }
        for (chat, line) in telegram {
            self.telegram.enqueue(chat, line).await;
        }
        Ok(is_full)
    }

    fn render(
        &self,
        notification: &PendingNotification,
        limit: usize,
    ) -> Option<(NotificationKind, NotificationText)> {
        let Some(kind) = NotificationKind::from_wire(&notification.kind) else {
            tracing::warn!(uuid = %notification.uuid, kind = %notification.kind, "Unknown notification type");
            return None;
        };
        if matches!(kind, NotificationKind::Operation(_))
            && notification.data["status"] == OperationStatus::Running.as_wire()
        {
            return None;
        }
        if matches!(
            kind,
            NotificationKind::Operation(OperationKind::ExportAccount)
        ) && notification.data["status"] == OperationStatus::Success.as_wire()
            && !notification.data["result"]
                .as_str()
                .is_some_and(AccountArchive::valid_key)
        {
            return None;
        }
        match self
            .renderer
            .render(notification.language, kind, &notification.data, limit)
        {
            Ok(text) => Some((kind, text)),
            Err(error) => {
                tracing::warn!(uuid = %notification.uuid, kind = kind.as_wire(), %error, "Invalid notification payload");
                None
            }
        }
    }
}

impl PendingNotification {
    fn message(&self, kind: NotificationKind, text: &NotificationText) -> NotificationMessage {
        NotificationMessage {
            uuid: self.uuid,
            user_uuid: self.settings.user_uuid,
            kind,
            data: NotificationContext::from_payload(kind, &self.data),
            unit: self.unit.clone(),
            create_datetime: self.at,
            small_text: text.small.clone(),
            table_text: text.table.clone(),
            big_text: text.body.clone(),
            is_read: self.is_read,
            read_datetime: self.read_at,
        }
    }
}

impl<R: NotificationDeliveries> DeleteExpiredDataPipeAlerts<R> {
    const RETENTION: TimeDelta = TimeDelta::days(90);
    const BATCH_SIZE: i64 = 1_000;

    pub async fn execute(&self) -> Result<u64> {
        let cutoff = Utc::now().naive_utc() - Self::RETENTION;
        let mut total = 0;
        loop {
            let count = self.0.delete_old_alerts(cutoff, Self::BATCH_SIZE).await?;
            total += count;
            if count < Self::BATCH_SIZE as u64 {
                return Ok(total);
            }
        }
    }
}
