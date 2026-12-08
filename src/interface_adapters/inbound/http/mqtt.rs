use std::sync::Arc;
use std::time::Duration;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, RawQuery, State},
    http::HeaderMap,
    routing::post,
};
use chrono::Utc;
use moka::{policy::EvictionPolicy, sync::Cache};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use url::form_urlencoded;

use super::{ApiError, ValidationIssue, post_only};
use crate::entities::devices::topics::{MqttAction, MqttAuthorization};
use crate::use_cases::devices::access::{AuthorizeMqttTopic, MqttTopics};
use crate::use_cases::identity::{AgentAccounts, AgentTokens};

pub struct MqttApi<A, T> {
    authorize: AuthorizeMqttTopic<A, T>,
    allowed: Cache<CacheKey, ()>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    token: [u8; 32],
    topic: String,
    action: MqttAction,
}

struct Request {
    action: MqttAction,
    token: String,
    topic: String,
}

#[derive(Serialize)]
struct Authorization {
    result: MqttAuthorization,
}

impl<A: MqttTopics + AgentAccounts + 'static, T: AgentTokens + 'static> MqttApi<A, T> {
    const CACHE_CAPACITY: u64 = 16_384;
    const CACHE_DURATION: Duration = Duration::from_secs(60);

    pub fn router(authorize: AuthorizeMqttTopic<A, T>, prefix: &str) -> Router {
        let allowed = Cache::builder()
            .max_capacity(Self::CACHE_CAPACITY)
            .time_to_live(Self::CACHE_DURATION)
            .eviction_policy(EvictionPolicy::lru())
            .build();
        Router::new()
            .route(
                &format!("{prefix}/mqtt/auth"),
                post(Self::check).fallback(post_only),
            )
            .route(
                &format!("{prefix}/units/auth"),
                post(Self::check).fallback(post_only),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(Self { authorize, allowed }))
    }

    async fn check(
        State(api): State<Arc<Self>>,
        RawQuery(query): RawQuery,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Result<Json<Authorization>, ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let Request {
            action,
            token,
            topic,
        } = Request::parse(query.as_deref(), body)?;
        let key = CacheKey {
            token: Sha256::digest(token.as_bytes()).into(),
            topic,
            action,
        };
        if api.allowed.get(&key).is_some() {
            return Ok(Json(Authorization {
                result: MqttAuthorization::Allow,
            }));
        }
        let result = match api
            .authorize
            .execute(&token, &key.topic, action, Utc::now())
            .await
        {
            Ok(permit) => {
                if permit.cacheable {
                    api.allowed.insert(key, ());
                }
                MqttAuthorization::Allow
            }
            Err(error) => {
                tracing::info!(error = %format_args!("{error:#}"), "MQTT authorization denied");
                MqttAuthorization::Deny
            }
        };
        Ok(Json(Authorization { result }))
    }
}

impl Request {
    const ACTION: &str = "action";
    const TOKEN: &str = "token";
    const TOPIC: &str = "topic";

    fn parse(query: Option<&str>, body: Option<Value>) -> Result<Self, ApiError> {
        let action = form_urlencoded::parse(query.unwrap_or_default().as_bytes())
            .filter_map(|(name, value)| (name == Self::ACTION).then_some(value))
            .last();
        let action = match action.as_deref() {
            None => Err(ValidationIssue::missing(
                ["query", Self::ACTION],
                Value::Null,
            )),
            Some(text) => text.parse().map_err(|_| {
                ValidationIssue::enum_value(
                    ["query", Self::ACTION],
                    text,
                    format!("'{}' or '{}'", MqttAction::PUBLISH, MqttAction::SUBSCRIBE),
                )
            }),
        };
        let (action, detail) = match action {
            Ok(action) => (Some(action), Vec::new()),
            Err(issue) => (None, vec![issue]),
        };
        let [token, topic] = ValidationIssue::strings(body, [Self::TOKEN, Self::TOPIC], detail)?;
        let action = action.ok_or_else(|| anyhow::anyhow!("Missing validated MQTT action"))?;
        Ok(Self {
            action,
            token,
            topic,
        })
    }
}
