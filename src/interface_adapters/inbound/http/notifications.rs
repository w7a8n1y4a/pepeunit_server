use std::{
    convert::Infallible,
    future,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    http::HeaderValue,
    response::{
        IntoResponse, Response,
        sse::{Event, Sse},
    },
    routing::{get, patch},
};
use chrono::{DateTime, Utc};
use futures_util::{StreamExt, stream};
use serde::Serialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::validation::utc_timestamp;
use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only,
    session,
};
use crate::entities::notifications::{
    NotificationContext, NotificationKind, NotificationMessage, NotificationSettings,
    NotificationUnit,
};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::notifications::{
    ChangeNotificationSettings, ChangePreferences, ListNotifications, MarkAllNotificationsRead,
    MarkNotificationRead, NotificationCursor, NotificationFilter, NotificationInbox,
    NotificationStream, ReadNotification, ReadNotificationSettings, SubscribeNotifications,
};
use crate::use_cases::pagination::PageRequest;

pub struct NotificationsApi<R, T, S> {
    pub identity: ResolveAgent<T, R>,
    pub read: ReadNotification<R>,
    pub list: ListNotifications<R>,
    pub mark: MarkNotificationRead<R>,
    pub mark_all: MarkAllNotificationsRead<R>,
    pub read_settings: ReadNotificationSettings<R>,
    pub change_settings: ChangeNotificationSettings<R>,
    pub subscribe: SubscribeNotifications<R, S>,
    pub instance: Arc<PublishedView>,
    pub shutdown: CancellationToken,
}

#[derive(Serialize)]
struct NotificationResponse {
    uuid: Uuid,
    create_datetime: String,
    #[serde(rename = "type")]
    kind: NotificationKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    unit: Option<NotificationUnit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<NotificationContext>,
    small_text: String,
    table_text: String,
    big_text: Option<String>,
    is_read: bool,
    read_datetime: Option<String>,
    user_uuid: Uuid,
}

#[derive(Serialize)]
struct NotificationsResponse {
    count: i64,
    notifications: Vec<NotificationResponse>,
}

#[derive(Serialize)]
struct SettingsResponse {
    uuid: Uuid,
    user_uuid: Uuid,
    is_scheduled_alert_enable: bool,
    scheduled_notification_time: String,
    is_data_pipe_alert_enable: bool,
    is_telegram_alert_enable: bool,
}

impl From<NotificationMessage> for NotificationResponse {
    fn from(message: NotificationMessage) -> Self {
        Self {
            uuid: message.uuid,
            create_datetime: utc_timestamp(message.create_datetime),
            kind: message.kind,
            unit: message.unit,
            data: message.data,
            small_text: message.small_text,
            table_text: message.table_text,
            big_text: message.big_text,
            is_read: message.is_read,
            read_datetime: message.read_datetime.map(utc_timestamp),
            user_uuid: message.user_uuid,
        }
    }
}

impl From<NotificationSettings> for SettingsResponse {
    fn from(settings: NotificationSettings) -> Self {
        Self {
            uuid: settings.uuid,
            user_uuid: settings.user_uuid,
            is_scheduled_alert_enable: settings.is_scheduled_alert_enable,
            scheduled_notification_time: settings.scheduled_notification_time,
            is_data_pipe_alert_enable: settings.is_data_pipe_alert_enable,
            is_telegram_alert_enable: settings.is_telegram_alert_enable,
        }
    }
}

impl<R, T, S> NotificationsApi<R, T, S>
where
    R: NotificationInbox + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    S: NotificationStream + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/notifications");
        Router::new()
            .route(&base, get(Self::list).head(get_only))
            .route(
                &format!("{base}/settings"),
                get(Self::settings).patch(Self::change).head(get_only),
            )
            .route(&format!("{base}/read"), patch(Self::mark_all))
            .route(&format!("{base}/stream"), get(Self::events).head(get_only))
            .route(&format!("{base}/{{uuid}}"), get(Self::read).head(get_only))
            .route(&format!("{base}/{{uuid}}/read"), patch(Self::mark))
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<Json<NotificationsResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = NotificationQuery::parse(query.as_deref())?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let page = api
            .list
            .execute(&identity.agent, filter, page, maximum)
            .await?;
        Ok(Json(NotificationsResponse {
            count: page.total_count,
            notifications: page.items.into_iter().map(Into::into).collect(),
        }))
    }

    async fn read(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<NotificationResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        Ok(Json(api.read.execute(&identity.agent, uuid).await?.into()))
    }

    async fn mark(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<NotificationResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        Ok(Json(api.mark.execute(&identity.agent, uuid).await?.into()))
    }

    async fn mark_all(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Json<u64>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        Ok(Json(api.mark_all.execute(&identity.agent).await?))
    }

    async fn settings(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Json<SettingsResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        Ok(Json(
            api.read_settings.execute(&identity.agent).await?.into(),
        ))
    }

    async fn change(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: Bytes,
    ) -> Result<Json<SettingsResponse>, ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let change = PreferencesBody::parse(body)?;
        Ok(Json(
            api.change_settings
                .execute(&identity.agent, change)
                .await?
                .into(),
        ))
    }

    async fn events(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Response, ApiError> {
        const SESSION_CHECK_INTERVAL: Duration = Duration::from_secs(60);
        let identity = session(&api.identity, &headers).await?;
        let expires_at = identity.expires_at.map(|timestamp| {
            let remaining = DateTime::from_timestamp(timestamp, 0)
                .and_then(|expires| (expires - Utc::now()).to_std().ok())
                .unwrap_or_default();
            tokio::time::Instant::now() + remaining
        });
        let feed = api.subscribe.execute(&identity.agent).await?;
        let events = stream::unfold(
            (feed, api, headers, Instant::now() + SESSION_CHECK_INTERVAL),
            |(mut feed, api, headers, mut check_at)| async move {
                if Instant::now() >= check_at {
                    let identity = session(&api.identity, &headers).await.ok()?;
                    api.subscribe.subscriber(&identity.agent).ok()?;
                    check_at = Instant::now() + SESSION_CHECK_INTERVAL;
                }
                let next = tokio::select! {
                    () = api.shutdown.cancelled() => return None,
                    next = feed.next() => next,
                };
                let event = match next {
                    Ok(Some(message)) => {
                        match Event::default().json_data(NotificationResponse::from(message)) {
                            Ok(event) => event,
                            Err(error) => {
                                tracing::warn!(%error, "Cannot encode notification event");
                                return None;
                            }
                        }
                    }
                    Ok(None) => Event::default().comment("ping"),
                    Err(error) => {
                        tracing::warn!(%error, "Notification subscription stopped");
                        return None;
                    }
                };
                Some((Ok::<_, Infallible>(event), (feed, api, headers, check_at)))
            },
        );
        let connected =
            stream::once(async { Ok::<_, Infallible>(Event::default().comment("connected")) });
        let until_expired = async move {
            match expires_at {
                Some(at) => tokio::time::sleep_until(at).await,
                None => future::pending().await,
            }
        };
        let mut response =
            Sse::new(connected.chain(events).take_until(until_expired)).into_response();
        response
            .headers_mut()
            .insert("x-accel-buffering", HeaderValue::from_static("no"));
        Ok(response)
    }
}

struct NotificationQuery;

impl NotificationQuery {
    fn parse(query: Option<&str>) -> Result<(NotificationFilter, PageRequest), ApiError> {
        let query = Query::new(query);
        let mut detail = Vec::new();
        let is_read = query.boolean("is_read", &mut detail);
        let page = query.page(&mut detail);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let mut kinds: Vec<_> = query.all("type").map(str::to_owned).collect();
        if kinds.is_empty() {
            kinds.extend(NotificationKind::wire_names().map(str::to_owned));
        }
        Ok((NotificationFilter { is_read, kinds }, page))
    }
}

struct PreferencesBody;

impl PreferencesBody {
    const SCHEDULED: &str = "is_scheduled_alert_enable";
    const TIME: &str = "scheduled_notification_time";
    const DATA_PIPE: &str = "is_data_pipe_alert_enable";
    const TELEGRAM: &str = "is_telegram_alert_enable";

    fn parse(body: Option<Value>) -> Result<ChangePreferences, ApiError> {
        let fields = ValidationIssue::object(body).map_err(ValidationIssue::into_request)?;
        let mut detail = Vec::new();
        let scheduled = ValidationIssue::optional_boolean(&fields, Self::SCHEDULED)
            .map_err(|issue| detail.push(issue));
        let time = ValidationIssue::optional_text(&fields, Self::TIME)
            .and_then(|value| {
                if let Some(value) = &value
                    && !NotificationSettings::valid_schedule(value)
                {
                    return Err(ValidationIssue::coded(
                        Self::TIME,
                        ErrorCode::NotificationTimeInvalid,
                        "scheduled_notification_time must be HH:MM in UTC",
                        Value::from(value.clone()),
                    ));
                }
                Ok(value)
            })
            .map_err(|issue| detail.push(issue));
        let data_pipe = ValidationIssue::optional_boolean(&fields, Self::DATA_PIPE)
            .map_err(|issue| detail.push(issue));
        let telegram = ValidationIssue::optional_boolean(&fields, Self::TELEGRAM)
            .map_err(|issue| detail.push(issue));
        match (scheduled, time, data_pipe, telegram) {
            (Ok(scheduled), Ok(time), Ok(data_pipe), Ok(telegram)) => Ok(ChangePreferences {
                is_scheduled_alert_enable: scheduled,
                scheduled_notification_time: time,
                is_data_pipe_alert_enable: data_pipe,
                is_telegram_alert_enable: telegram,
            }),
            _ => Err(ApiError::Request(ValidationResponse { detail })),
        }
    }
}
