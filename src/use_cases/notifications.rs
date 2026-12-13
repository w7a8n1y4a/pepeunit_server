use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use chrono::{NaiveDateTime, Utc};
use uuid::Uuid;

use crate::entities::identity::{Agent, UserRole};
use crate::entities::notifications::{NotificationMessage, NotificationSettings};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::pagination::{Page, PageRequest, Paged};

pub struct NotificationFilter {
    pub is_read: Option<bool>,
    pub kinds: Vec<String>,
}

#[derive(Default)]
pub struct ChangePreferences {
    pub is_scheduled_alert_enable: Option<bool>,
    pub scheduled_notification_time: Option<String>,
    pub is_data_pipe_alert_enable: Option<bool>,
    pub is_telegram_alert_enable: Option<bool>,
}

pub trait NotificationRuntime: Send + Sync {
    fn notifications_enabled(&self) -> impl Future<Output = Result<bool>> + Send;
    fn notification_stream_timeout(&self) -> impl Future<Output = Result<Duration>> + Send;
}

pub trait NotificationInbox: NotificationRuntime {
    fn message(
        &self,
        uuid: Uuid,
    ) -> impl Future<Output = Result<Option<NotificationMessage>>> + Send;
    fn messages(
        &self,
        user: Uuid,
        filters: NotificationFilter,
        page: Page,
    ) -> impl Future<Output = Result<Paged<NotificationMessage>>> + Send;
    fn mark_read(
        &self,
        uuid: Uuid,
        time: NaiveDateTime,
    ) -> impl Future<Output = Result<Option<NotificationMessage>>> + Send;
    fn mark_all_read(
        &self,
        user: Uuid,
        time: NaiveDateTime,
    ) -> impl Future<Output = Result<u64>> + Send;
    fn notification_settings(
        &self,
        user: Uuid,
    ) -> impl Future<Output = Result<NotificationSettings>> + Send;
    fn change_notification_settings(
        &self,
        user: Uuid,
        change: ChangePreferences,
    ) -> impl Future<Output = Result<NotificationSettings>> + Send;
}

pub trait NotificationStream: Send + Sync {
    type Cursor: NotificationCursor;

    fn subscribe(
        &self,
        user: Uuid,
        timeout: Duration,
    ) -> impl Future<Output = Result<Self::Cursor>> + Send;
}

pub trait NotificationCursor: Send + 'static {
    fn next(&mut self) -> impl Future<Output = Result<Option<NotificationMessage>>> + Send;
}

pub struct ListNotifications<R>(pub R);
pub struct ReadNotification<R>(pub R);
pub struct MarkNotificationRead<R>(pub R);
pub struct MarkAllNotificationsRead<R>(pub R);
pub struct ReadNotificationSettings<R>(pub R);
pub struct ChangeNotificationSettings<R>(pub R);
pub struct SubscribeNotifications<R, S> {
    pub runtime: R,
    pub stream: S,
}

impl<R: NotificationInbox> ListNotifications<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: NotificationFilter,
        page: PageRequest,
        max: i32,
    ) -> Result<Paged<NotificationMessage>, ApplicationError> {
        let page = page.validate(max)?;
        let user = owner(&self.0, agent).await?;
        Ok(self.0.messages(user, filter, page).await?)
    }
}

impl<R: NotificationInbox> ReadNotification<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<NotificationMessage, ApplicationError> {
        owned_message(&self.0, agent, uuid).await
    }
}

impl<R: NotificationInbox> MarkNotificationRead<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<NotificationMessage, ApplicationError> {
        let message = owned_message(&self.0, agent, uuid).await?;
        if message.is_read {
            return Ok(message);
        }
        self.0
            .mark_read(uuid, Utc::now().naive_utc())
            .await?
            .ok_or_else(|| missing_message().into())
    }
}

impl<R: NotificationInbox> MarkAllNotificationsRead<R> {
    pub async fn execute(&self, agent: &Agent) -> Result<u64, ApplicationError> {
        let user = owner(&self.0, agent).await?;
        Ok(self.0.mark_all_read(user, Utc::now().naive_utc()).await?)
    }
}

impl<R: NotificationInbox> ReadNotificationSettings<R> {
    pub async fn execute(&self, agent: &Agent) -> Result<NotificationSettings, ApplicationError> {
        let user = owner(&self.0, agent).await?;
        Ok(self.0.notification_settings(user).await?)
    }
}

impl<R: NotificationInbox> ChangeNotificationSettings<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        change: ChangePreferences,
    ) -> Result<NotificationSettings, ApplicationError> {
        let user = owner(&self.0, agent).await?;
        Ok(self.0.change_notification_settings(user, change).await?)
    }
}

impl<R: NotificationRuntime, S: NotificationStream> SubscribeNotifications<R, S> {
    pub async fn execute(&self, agent: &Agent) -> Result<S::Cursor, ApplicationError> {
        let user = self.subscriber(agent).await?;
        let timeout = self.runtime.notification_stream_timeout().await?;
        Ok(self
            .stream
            .subscribe(user, timeout.max(Duration::from_secs(20)))
            .await?)
    }

    pub async fn subscriber(&self, agent: &Agent) -> Result<Uuid, ApplicationError> {
        enabled(&self.runtime).await?;
        if matches!(agent, Agent::Bot) {
            return Err(Fault::forbidden(
                ErrorCode::AccessNotificationNotAllowed,
                "Notification access not allowed",
            )
            .into());
        }
        Ok(Authorization(agent).user(UserRole::User)?.uuid)
    }
}

async fn owner(
    runtime: &impl NotificationRuntime,
    agent: &Agent,
) -> Result<Uuid, ApplicationError> {
    enabled(runtime).await?;
    Ok(Authorization(agent).user(UserRole::User)?.uuid)
}

async fn enabled(runtime: &impl NotificationRuntime) -> Result<(), ApplicationError> {
    if !runtime.notifications_enabled().await? {
        return Err(Fault::feature_disabled().into());
    }
    Ok(())
}

async fn owned_message(
    inbox: &impl NotificationInbox,
    agent: &Agent,
    uuid: Uuid,
) -> Result<NotificationMessage, ApplicationError> {
    owner(inbox, agent).await?;
    let message = inbox.message(uuid).await?.ok_or_else(missing_message)?;
    Authorization(agent).check_creator(Some(message.user_uuid), "Notification")?;
    Ok(message)
}

fn missing_message() -> Fault {
    Fault::invalid(
        ErrorCode::NotificationNotFound,
        "Notification does not exist",
    )
}
pub mod delivery;
pub mod reports;
