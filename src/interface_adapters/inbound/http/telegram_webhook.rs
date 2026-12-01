use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value, json};

use super::{ApiError, ValidationIssue};
use crate::interface_adapters::inbound::telegram::protocol::{
    BotIdentity, TelegramDispatcher, TelegramUpdate,
};
use crate::use_cases::{
    errors::ApplicationError,
    identity::telegram::{TelegramMode, TelegramRuntime, TelegramSettings},
};

pub const TELEGRAM_WEBHOOK_PATH: &str = "/bot";

pub struct TelegramWebhook<R, D> {
    pub runtime: R,
    pub dispatcher: Arc<D>,
    pub settings: TelegramSettings,
    pub bot: BotIdentity,
    pub secret: String,
}

impl<R: TelegramRuntime + 'static, D: TelegramDispatcher + 'static> TelegramWebhook<R, D> {
    const SECRET_HEADER: &str = "x-telegram-bot-api-secret-token";

    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}{TELEGRAM_WEBHOOK_PATH}"),
                post(Self::update),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn update(
        State(server): State<Arc<Self>>,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Result<Response, ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let fields = ValidationIssue::object(body).map_err(ValidationIssue::into_request)?;
        let input = ValidationIssue::required_field(&fields, "update_id")
            .map_err(ValidationIssue::into_request)?;
        let _ =
            ValidationIssue::integer(input, "update_id").map_err(ValidationIssue::into_request)?;
        let update: TelegramUpdate =
            serde_json::from_value(Value::Object(fields)).map_err(|error| {
                ValidationIssue::new("value_error", ["body"], error.to_string(), Value::Null)
                    .into_request()
            })?;
        let valid = headers.get(Self::SECRET_HEADER).is_some_and(|value| {
            let provided = value.as_bytes();
            let secret = server.secret.as_bytes();
            provided.len() == secret.len() && openssl::memcmp::eq(provided, secret)
        });
        if !valid {
            return Ok((
                StatusCode::FORBIDDEN,
                Json(json!({"detail": "Invalid Telegram webhook token"})),
            )
                .into_response());
        }
        let current = server
            .runtime
            .telegram_settings()
            .await
            .map_err(ApplicationError::from)?;
        if current.enabled && current.mode == TelegramMode::Webhook {
            let settings = TelegramSettings {
                token: server.settings.token.clone(),
                proxy: server.settings.proxy.clone(),
                ..current
            };
            server
                .dispatcher
                .dispatch(server.bot, &settings, TelegramMode::Webhook, update)
                .await;
        }
        Ok(StatusCode::NO_CONTENT.into_response())
    }
}
