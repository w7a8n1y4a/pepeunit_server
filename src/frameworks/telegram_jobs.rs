use std::{sync::Arc, time::Duration};

use anyhow::Result;
use serde::Deserialize;
use serde_json::json;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::interface_adapters::{
    inbound::telegram::protocol::{BotCommand, BotIdentity, TelegramDispatcher, UpdateType},
    outbound::telegram::{TelegramApi, TelegramFailure},
};
use crate::use_cases::{
    identity::telegram::{MenuAccess, TelegramMode, TelegramRuntime, TelegramSettings},
    instances::InstanceHttpRuntime,
};

pub(super) struct TelegramBotJob<R, D> {
    pub runtime: R,
    pub api: TelegramApi<R>,
    pub dispatcher: Arc<D>,
    pub settings: TelegramSettings,
    pub bot: BotIdentity,
    pub webhook: String,
    pub secret: String,
}

#[derive(Deserialize)]
struct WebhookInfo {
    url: String,
    allowed_updates: Option<Vec<String>>,
}

impl<R, D> TelegramBotJob<R, D>
where
    R: TelegramRuntime + InstanceHttpRuntime + 'static,
    D: TelegramDispatcher + 'static,
{
    const RETRY_DELAY: Duration = Duration::from_secs(5);
    const WEBHOOK_CHECK: Duration = Duration::from_secs(60);

    pub fn spawn(self, shutdown: CancellationToken) -> JoinHandle<()> {
        tokio::spawn(async move {
            tokio::select! {
                () = shutdown.cancelled() => {}
                () = self.run() => {}
            }
        })
    }

    async fn run(self) {
        let defaults = json!({
            "commands": BotCommand::for_access(&MenuAccess::default()),
            "scope": {"type": "all_private_chats"},
        });
        if let Err(error) = self
            .api
            .call::<bool>(&self.settings, "setMyCommands", &defaults)
            .await
        {
            tracing::warn!(error = %format_args!("{error:#}"), "Cannot set Telegram default commands");
        }
        match self.settings.mode {
            TelegramMode::Webhook => self.maintain_webhook().await,
            TelegramMode::Polling => self.poll().await,
        }
    }

    async fn maintain_webhook(&self) {
        let mut registered = false;
        loop {
            let next = match self.configure_webhook(registered).await {
                Ok(current) => {
                    if current && !registered {
                        tracing::info!(
                            proxy_configured = !self.settings.proxy.trim().is_empty(),
                            "Telegram webhook registered"
                        );
                    }
                    registered = current;
                    Self::WEBHOOK_CHECK
                }
                Err(error) => Self::retry_delay("Telegram webhook registration failed", &error),
            };
            tokio::time::sleep(next).await;
        }
    }

    async fn configure_webhook(&self, registered: bool) -> Result<bool> {
        let current: WebhookInfo = self
            .api
            .call(&self.settings, "getWebhookInfo", &json!({}))
            .await?;
        let mut active = current.allowed_updates.unwrap_or_default();
        active.sort_unstable();
        let expected = UpdateType::ALL.map(|update| update.as_ref().to_owned());
        if registered && current.url == self.webhook && active == expected {
            return Ok(true);
        }
        let payload = json!({
            "url": self.webhook,
            "secret_token": self.secret,
            "allowed_updates": UpdateType::ALL,
            "drop_pending_updates": !current.url.is_empty() && current.url != self.webhook,
        });
        self.api.call(&self.settings, "setWebhook", &payload).await
    }

    async fn poll(&self) {
        loop {
            match self
                .api
                .call::<bool>(&self.settings, "deleteWebhook", &json!({}))
                .await
            {
                Ok(_) => {
                    tracing::info!(
                        proxy_configured = !self.settings.proxy.trim().is_empty(),
                        "Telegram polling started"
                    );
                    break;
                }
                Err(error) => {
                    tokio::time::sleep(Self::retry_delay(
                        "Cannot switch Telegram to polling",
                        &error,
                    ))
                    .await
                }
            }
        }
        let mut offset = None;
        loop {
            match self.api.poll(&self.settings, offset).await {
                Ok(updates) if updates.is_empty() => {}
                Ok(updates) => {
                    let current = match self.runtime.telegram_settings().await {
                        Ok(current) => current,
                        Err(error) => {
                            tokio::time::sleep(Self::retry_delay(
                                "Cannot read settings for Telegram updates",
                                &error,
                            ))
                            .await;
                            continue;
                        }
                    };
                    let settings = TelegramSettings {
                        token: self.settings.token.clone(),
                        proxy: self.settings.proxy.clone(),
                        ..current
                    };
                    for update in updates {
                        offset = Some(update.update_id.saturating_add(1));
                        if settings.enabled {
                            self.dispatcher
                                .dispatch(self.bot, &settings, TelegramMode::Polling, update)
                                .await;
                        }
                    }
                }
                Err(error) => {
                    tokio::time::sleep(Self::retry_delay("Telegram polling failed", &error)).await
                }
            }
        }
    }

    fn retry_delay(message: &'static str, error: &anyhow::Error) -> Duration {
        if let Some(retry) = error
            .downcast_ref::<TelegramFailure>()
            .and_then(|failure| failure.retry_after)
        {
            return retry;
        }
        tracing::warn!(error = %format_args!("{error:#}"), "{message}");
        Self::RETRY_DELAY
    }
}
