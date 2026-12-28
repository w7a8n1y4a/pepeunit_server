use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use reqwest::{Client, Method, Proxy, Url, redirect::Policy};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::sync::{Mutex, RwLock};
use tokio_util::task::TaskTracker;

use crate::entities::identity::accounts::UserProfile;
use crate::interface_adapters::inbound::telegram::transport::BotReply;
use crate::use_cases::notifications::delivery::TelegramAlertText;

impl TelegramAlertText {
    pub(crate) fn render(&self, limit: usize) -> String {
        match self {
            Self::Message(text) => BotReply::escape(&BotReply::shorten(text, limit)),
            Self::Table(table) => format!(
                "<pre>{}</pre>",
                BotReply::escape(&BotReply::shorten(table, limit))
            ),
            Self::ExportKey(lang, key) => format!(
                "{} <code>{}</code>",
                lang.text(
                    "ExportAccount: Success: Key:",
                    "Экспорт аккаунта: Успешно: Ключ:"
                ),
                BotReply::escape(key)
            ),
        }
    }
}
use crate::interface_adapters::inbound::telegram::dispatch::{
    BotDocument, BotDocuments, DocumentContent,
};
use crate::interface_adapters::inbound::telegram::protocol::{
    BotCommand, TelegramTransport, TelegramUpdate, UpdateType,
};
use crate::use_cases::identity::registration::RefreshAccountMenu;
use crate::use_cases::identity::telegram::{
    MenuAccess, ReadTelegramMenu, TelegramAccounts, TelegramRuntime, TelegramSettings,
};
use crate::use_cases::instances::{HttpTimeouts, InstanceHttpRuntime};

#[derive(Clone)]
pub struct TelegramApi<R> {
    runtime: R,
    origin: Arc<str>,
    client: Arc<RwLock<Option<TelegramConnection>>>,
}

struct TelegramConnection {
    proxy: String,
    timeouts: HttpTimeouts,
    client: Client,
}

#[derive(Deserialize)]
struct TelegramReply<T> {
    ok: bool,
    description: Option<String>,
    result: Option<T>,
    error_code: Option<u16>,
    parameters: Option<TelegramParameters>,
}

#[derive(Deserialize)]
struct TelegramParameters {
    retry_after: Option<u64>,
}

#[derive(Deserialize)]
struct WebhookInfo {
    url: String,
    allowed_updates: Option<Vec<String>>,
}

#[derive(Debug, thiserror::Error)]
#[error("Telegram Bot API: {description}")]
pub struct TelegramFailure {
    pub code: u16,
    pub description: String,
    pub retry_after: Option<Duration>,
}

impl TelegramFailure {
    pub fn chat_unavailable(&self) -> bool {
        self.code == 403
            || (self.code == 400
                && self
                    .description
                    .to_ascii_lowercase()
                    .contains("chat not found"))
    }
}

impl<R: InstanceHttpRuntime> TelegramApi<R> {
    pub fn new(runtime: R) -> Self {
        Self::with_origin(runtime, "https://api.telegram.org")
    }

    pub fn with_origin(runtime: R, origin: &str) -> Self {
        Self {
            runtime,
            origin: Arc::from(origin.trim_end_matches('/')),
            client: Arc::new(RwLock::new(None)),
        }
    }

    pub async fn call<T: serde::de::DeserializeOwned>(
        &self,
        settings: &TelegramSettings,
        method: &str,
        payload: &Value,
    ) -> Result<T> {
        self.request(settings, method, payload, None).await
    }

    pub async fn poll(
        &self,
        settings: &TelegramSettings,
        offset: Option<i64>,
    ) -> Result<Vec<TelegramUpdate>> {
        const POLL_SECONDS: u64 = 10;
        let deadline =
            self.runtime.http_timeouts().await?.request + Duration::from_secs(POLL_SECONDS);
        self.request(
            settings,
            "getUpdates",
            &json!({
                "timeout": POLL_SECONDS,
                "offset": offset,
                "allowed_updates": UpdateType::ALL,
            }),
            Some(deadline),
        )
        .await
    }

    pub(crate) async fn set_default_commands(&self, settings: &TelegramSettings) -> Result<bool> {
        self.call(
            settings,
            "setMyCommands",
            &json!({
                "commands": BotCommand::for_access(&MenuAccess::default()),
                "scope": {"type": "all_private_chats"},
            }),
        )
        .await
    }

    pub(crate) async fn register_webhook(
        &self,
        settings: &TelegramSettings,
        webhook: &str,
        secret: &str,
        registered: bool,
    ) -> Result<bool> {
        let current: WebhookInfo = self.call(settings, "getWebhookInfo", &json!({})).await?;
        let mut active = current.allowed_updates.unwrap_or_default();
        active.sort_unstable();
        let expected = UpdateType::ALL.map(|update| update.as_ref().to_owned());
        if registered && current.url == webhook && active == expected {
            return Ok(true);
        }
        self.call(
            settings,
            "setWebhook",
            &json!({
                "url": webhook,
                "secret_token": secret,
                "allowed_updates": UpdateType::ALL,
                "drop_pending_updates": !current.url.is_empty() && current.url != webhook,
            }),
        )
        .await
    }

    pub(crate) async fn delete_webhook(&self, settings: &TelegramSettings) -> Result<bool> {
        self.call(settings, "deleteWebhook", &json!({})).await
    }

    pub(crate) async fn send_alert(
        &self,
        settings: &TelegramSettings,
        chat: &str,
        text: &str,
    ) -> Result<()> {
        let _: Value = self
            .call(
                settings,
                "sendMessage",
                &json!({"chat_id": chat, "text": text, "parse_mode":"HTML"}),
            )
            .await?;
        Ok(())
    }

    async fn request<T: DeserializeOwned>(
        &self,
        settings: &TelegramSettings,
        method: &str,
        payload: &Value,
        deadline: Option<Duration>,
    ) -> Result<T> {
        let client = self.connection(&settings.proxy).await?;
        let url = self.method_url(settings, method);
        let mut request = client.request(Method::POST, url).json(payload);
        if let Some(deadline) = deadline {
            request = request.timeout(deadline);
        }
        let response = request
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .with_context(|| {
                let route = if settings.proxy.trim().is_empty() {
                    "direct"
                } else {
                    "configured proxy"
                };
                format!("Call Telegram Bot API {method} via {route}")
            })?;
        Self::decode(response).await
    }

    fn method_url(&self, settings: &TelegramSettings, method: &str) -> String {
        format!("{}/bot{}/{method}", self.origin, settings.token)
    }

    async fn decode<T: DeserializeOwned>(response: reqwest::Response) -> Result<T> {
        let status = response.status();
        let reply = response
            .json::<TelegramReply<T>>()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Decode Telegram Bot API response")?;
        if !reply.ok {
            return Err(TelegramFailure {
                code: reply.error_code.unwrap_or(status.as_u16()),
                description: reply
                    .description
                    .unwrap_or_else(|| "request rejected".into()),
                retry_after: reply
                    .parameters
                    .and_then(|details| details.retry_after)
                    .map(Duration::from_secs),
            }
            .into());
        }
        reply.result.context("Telegram Bot API result is missing")
    }

    async fn connection(&self, proxy: &str) -> Result<Client> {
        let proxy = proxy.trim();
        let timeouts = self.runtime.http_timeouts().await?;
        let active = self
            .client
            .read()
            .await
            .as_ref()
            .filter(|active| active.timeouts == timeouts && active.proxy == proxy)
            .map(|active| active.client.clone());
        if let Some(client) = active {
            return Ok(client);
        }
        let builder = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .connect_timeout(timeouts.connect)
            .timeout(timeouts.request);
        let builder = if proxy.is_empty() {
            builder
        } else {
            let mut url = Url::parse(proxy).context("Parse Telegram proxy URL")?;
            if url.scheme() == "socks5" {
                url.set_scheme("socks5h")
                    .map_err(|()| anyhow::anyhow!("Enable proxy DNS for Telegram SOCKS5"))?;
            }
            builder.proxy(
                Proxy::all(url)
                    .map_err(reqwest::Error::without_url)
                    .context("Configure Telegram proxy")?,
            )
        };
        let client = builder
            .build()
            .context("Configure Telegram Bot API client")?;
        self.client.write().await.replace(TelegramConnection {
            proxy: proxy.to_owned(),
            timeouts,
            client: client.clone(),
        });
        Ok(client)
    }
}

impl<R: InstanceHttpRuntime> TelegramTransport for TelegramApi<R> {
    async fn call<T: DeserializeOwned + Send>(
        &self,
        settings: &TelegramSettings,
        method: &str,
        payload: &Value,
    ) -> Result<T> {
        Self::call(self, settings, method, payload).await
    }
}

impl<R: InstanceHttpRuntime> BotDocuments for TelegramApi<R> {
    async fn send_document(
        &self,
        settings: &TelegramSettings,
        chat: i64,
        document: BotDocument,
    ) -> Result<()> {
        use reqwest::multipart::{Form, Part};
        let part = match &document.content {
            DocumentContent::Text(text) => Part::text(text.clone()),
            DocumentContent::File(path) => {
                Part::file(path).await.context("Open Telegram document")?
            }
        }
        .file_name(document.filename);
        let mut form = Form::new()
            .text("chat_id", chat.to_string())
            .part("document", part);
        if let Some(caption) = document.caption {
            form = form.text("caption", caption);
        }
        let client = self.connection(&settings.proxy).await?;
        let url = self.method_url(settings, "sendDocument");
        let response = client
            .post(url)
            .multipart(form)
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Send Telegram document")?;
        Self::decode::<Value>(response).await?;
        Ok(())
    }
}

#[derive(Clone)]
pub struct TelegramMenuRefresh<R> {
    runtime: R,
    api: TelegramApi<R>,
    tasks: TaskTracker,
    chats: Arc<[Mutex<()>]>,
}

impl<R> TelegramMenuRefresh<R> {
    const SHARDS: usize = 64;

    pub fn new(runtime: R, api: TelegramApi<R>) -> Self {
        Self {
            runtime,
            api,
            tasks: TaskTracker::new(),
            chats: (0..Self::SHARDS).map(|_| Mutex::new(())).collect(),
        }
    }

    pub async fn drain(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }
}

impl<R: InstanceHttpRuntime + TelegramRuntime + TelegramAccounts + Clone + 'static>
    RefreshAccountMenu for TelegramMenuRefresh<R>
{
    fn schedule_refresh(&self, user: &UserProfile) {
        let Some(chat) = user
            .telegram_chat_id
            .as_deref()
            .filter(|chat| chat.bytes().all(|byte| byte.is_ascii_digit()))
            .and_then(|chat| chat.parse::<u64>().ok())
            .filter(|chat| *chat != 0)
        else {
            return;
        };
        let job = self.clone();
        drop(self.tasks.spawn(async move {
            let _chat = job.chats[chat as usize % Self::SHARDS].lock().await;
            if let Err(error) = job.refresh(chat).await {
                tracing::warn!(%error, chat, "Could not refresh the Telegram menu");
            }
        }));
    }
}

impl<R: InstanceHttpRuntime + TelegramRuntime + TelegramAccounts + Clone + 'static>
    TelegramMenuRefresh<R>
{
    async fn refresh(&self, chat: u64) -> Result<()> {
        let menu = ReadTelegramMenu(self.runtime.clone())
            .execute(&chat.to_string())
            .await?;
        let Some((settings, access)) = menu else {
            return Ok(());
        };
        let payload = json!({
            "scope": {"type": "chat", "chat_id": chat},
            "commands": BotCommand::for_access(&access),
        });
        self.api
            .call::<bool>(&settings, "setMyCommands", &payload)
            .await?;
        Ok(())
    }
}
