use std::{sync::Arc, time::Duration};

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::interface_adapters::{
    inbound::telegram::protocol::{BotIdentity, TelegramDispatcher},
    outbound::telegram::{TelegramApi, TelegramFailure},
};
use crate::use_cases::{
    identity::telegram::{
        ReadTelegramUpdateSettings, TelegramMode, TelegramRuntime, TelegramSettings,
    },
    instances::InstanceHttpRuntime,
};

pub struct TelegramBotJob<R, D> {
    pub update_settings: ReadTelegramUpdateSettings<R>,
    pub api: TelegramApi<R>,
    pub dispatcher: Arc<D>,
    pub settings: TelegramSettings,
    pub bot: BotIdentity,
    pub webhook: String,
    pub secret: String,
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
        if let Err(error) = self.api.set_default_commands(&self.settings).await {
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
            let next = match self
                .api
                .register_webhook(&self.settings, &self.webhook, &self.secret, registered)
                .await
            {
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

    async fn poll(&self) {
        loop {
            match self.api.delete_webhook(&self.settings).await {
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
                    let settings = match self
                        .update_settings
                        .execute(TelegramMode::Polling, &self.settings)
                        .await
                    {
                        Ok(settings) => settings,
                        Err(error) => {
                            tokio::time::sleep(Self::retry_delay(
                                "Cannot read settings for Telegram updates",
                                &error,
                            ))
                            .await;
                            continue;
                        }
                    };
                    for update in updates {
                        offset = Some(update.update_id.saturating_add(1));
                        if let Some(settings) = &settings {
                            self.dispatcher
                                .dispatch(self.bot, settings, TelegramMode::Polling, update)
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
