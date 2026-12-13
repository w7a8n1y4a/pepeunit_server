use std::sync::Arc;
use std::time::Duration;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, RawQuery, State},
    http::{HeaderMap, header},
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
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::identity::{AgentAccounts, AgentTokens};

pub(crate) const MQTT_AUTH_PATH: &str = "/mqtt/auth";
pub(crate) const MQTT_CONNECT_ACTION: &str = "connect";

pub struct MqttApi<A, T> {
    authorize: AuthorizeMqttTopic<A, T>,
    allowed: Cache<CacheKey, ()>,
    broker_secret: String,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct CacheKey {
    token: [u8; 32],
    scope: Scope,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum Scope {
    Connect,
    Topic { name: String, action: MqttAction },
}

struct Request {
    scope: Scope,
    token: String,
}

#[derive(Serialize)]
struct Authorization {
    result: MqttAuthorization,
    #[serde(skip_serializing_if = "Option::is_none")]
    expire_at: Option<i64>,
}

impl<A: MqttTopics + AgentAccounts + 'static, T: AgentTokens + 'static> MqttApi<A, T> {
    const CACHE_CAPACITY: u64 = 16_384;
    const CACHE_DURATION: Duration = Duration::from_secs(30);
    const MAX_BODY_BYTES: usize = 16 * 1024;

    pub fn router(
        authorize: AuthorizeMqttTopic<A, T>,
        prefix: &str,
        broker_secret: String,
    ) -> Router {
        let allowed = Cache::builder()
            .max_capacity(Self::CACHE_CAPACITY)
            .time_to_live(Self::CACHE_DURATION)
            .eviction_policy(EvictionPolicy::lru())
            .build();
        Router::new()
            .route(
                &format!("{prefix}{MQTT_AUTH_PATH}"),
                post(Self::check).fallback(post_only),
            )
            .layer(DefaultBodyLimit::max(Self::MAX_BODY_BYTES))
            .with_state(Arc::new(Self {
                authorize,
                allowed,
                broker_secret,
            }))
    }

    async fn check(
        State(api): State<Arc<Self>>,
        RawQuery(query): RawQuery,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Result<Json<Authorization>, ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let Request { scope, token } = Request::parse(query.as_deref(), body)?;
        if scope == Scope::Connect && !api.is_broker(&headers) {
            return Ok(Json(Authorization {
                result: MqttAuthorization::Deny,
                expire_at: None,
            }));
        }
        let key = CacheKey {
            token: Sha256::digest(token.as_bytes()).into(),
            scope,
        };
        let connection = key.scope == Scope::Connect;
        if !connection && api.allowed.get(&key).is_some() {
            return Ok(Json(Authorization {
                result: MqttAuthorization::Allow,
                expire_at: None,
            }));
        }
        let now = Utc::now();
        let decision = match &key.scope {
            Scope::Connect => api.authorize.connect(&token, now).await,
            Scope::Topic { name, action } => {
                api.authorize.execute(&token, name, *action, now).await
            }
        };
        let (result, expire_at) = match decision {
            Ok(permit) => {
                if !connection && permit.expires_at.is_none() {
                    api.allowed.insert(key, ());
                }
                (
                    MqttAuthorization::Allow,
                    permit.expires_at.filter(|_| connection),
                )
            }
            Err(ApplicationError::Fault(fault)) => {
                tracing::debug!(code = ?fault.code, "MQTT access denied");
                (MqttAuthorization::Deny, None)
            }
            Err(ApplicationError::Internal(error)) => {
                tracing::warn!(%error, "MQTT authorization backend failed");
                (MqttAuthorization::Deny, None)
            }
        };
        Ok(Json(Authorization { result, expire_at }))
    }

    fn is_broker(&self, headers: &HeaderMap) -> bool {
        let mut provided = headers.get_all(header::AUTHORIZATION).iter();
        let secret_proof = provided
            .next()
            .and_then(|value| value.as_bytes().strip_prefix(b"Bearer "));
        secret_proof.is_some_and(|value| {
            let secret = self.broker_secret.as_bytes();
            provided.next().is_none()
                && value.len() == secret.len()
                && openssl::memcmp::eq(value, secret)
        })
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
        if action.as_deref() == Some(MQTT_CONNECT_ACTION) {
            let [token] = ValidationIssue::strings(body, [Self::TOKEN], Vec::new())?;
            return Ok(Self {
                scope: Scope::Connect,
                token,
            });
        }
        let action = match action.as_deref() {
            None => Err(ValidationIssue::missing(
                ["query", Self::ACTION],
                Value::Null,
            )),
            Some(text) => text.parse().map_err(|_| {
                ValidationIssue::enum_value(
                    ["query", Self::ACTION],
                    text,
                    format!(
                        "'{}', '{}' or '{MQTT_CONNECT_ACTION}'",
                        MqttAction::PUBLISH,
                        MqttAction::SUBSCRIBE
                    ),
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
            scope: Scope::Topic {
                name: topic,
                action,
            },
            token,
        })
    }
}
