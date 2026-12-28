use std::future::Future;

use anyhow::Result;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::entities::identity::UserRole;
use crate::use_cases::identity::telegram::{MenuAccess, TelegramMode, TelegramSettings};

#[derive(Clone, Copy)]
pub struct BotIdentity {
    pub id: u64,
}

impl BotIdentity {
    pub fn from_token(token: &str) -> Option<Self> {
        if token.chars().any(char::is_whitespace) {
            return None;
        }
        let (id, secret) = token.split_once(':')?;
        let id = id.parse::<u64>().ok()?;
        (!secret.is_empty()).then_some(Self { id })
    }
}

#[derive(Deserialize)]
pub struct TelegramUpdate {
    pub update_id: i64,
    pub message: Option<TelegramMessage>,
    pub callback_query: Option<TelegramCallback>,
}

#[derive(Deserialize)]
pub struct TelegramMessage {
    pub message_id: i64,
    pub chat: TelegramChat,
    #[serde(rename = "from")]
    pub sender: Option<TelegramUser>,
    pub text: Option<String>,
}

#[derive(Deserialize)]
pub struct TelegramCallback {
    pub id: String,
    pub message: Option<TelegramMessage>,
    #[serde(rename = "from")]
    pub sender: TelegramUser,
    pub data: Option<String>,
}

#[derive(Deserialize)]
pub struct TelegramUser {
    pub id: i64,
    pub username: Option<String>,
}

#[derive(Deserialize)]
pub struct TelegramChat {
    pub id: i64,
    #[serde(rename = "type")]
    pub kind: ChatType,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ChatType {
    Private,
    #[serde(other)]
    Other,
}

#[derive(Clone, Copy, Serialize, strum::AsRefStr, strum::EnumString)]
#[serde(rename_all = "lowercase")]
#[strum(serialize_all = "lowercase")]
pub enum TelegramCommand {
    Start,
    Help,
    Info,
    Repo,
    Unit,
    Peers,
    Dashboard,
    Alerts,
    Control,
}

#[derive(Serialize)]
pub struct BotCommand {
    pub command: TelegramCommand,
    pub description: &'static str,
}

impl BotCommand {
    pub fn for_access(access: &MenuAccess) -> Vec<Self> {
        use TelegramCommand as Command;
        let lang = access.language;
        let mut entries = vec![
            (
                Command::Start,
                lang.text(
                    "Start or link your Pepeunit account",
                    "Начать или привязать аккаунт Pepeunit",
                ),
            ),
            (
                Command::Help,
                lang.text("Show available commands", "Показать доступные команды"),
            ),
            (
                Command::Info,
                lang.text("Instance metrics", "Метрики инстанса"),
            ),
        ];
        if access.user.is_some() {
            entries.extend([
                (
                    Command::Repo,
                    lang.text("Browse repositories", "Список репозиториев"),
                ),
                (
                    Command::Unit,
                    lang.text(
                        "Browse units, topics and logs",
                        "Аппараты, топики и журналы",
                    ),
                ),
                (
                    Command::Peers,
                    lang.text("Browse known peers", "Известные инстансы"),
                ),
                (
                    Command::Dashboard,
                    lang.text("Browse your dashboards", "Мои панели"),
                ),
                (
                    Command::Alerts,
                    lang.text(
                        "Alerts and operation results",
                        "Уведомления и результаты операций",
                    ),
                ),
            ]);
        }
        if access.user.is_some_and(|user| user.role >= UserRole::Admin) {
            entries.push((
                Command::Control,
                lang.text("Instance administration", "Управление инстансом"),
            ));
        }
        entries
            .into_iter()
            .map(|(command, description)| Self {
                command,
                description,
            })
            .collect()
    }
}

#[derive(Clone, Copy, Serialize, strum::AsRefStr)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum UpdateType {
    CallbackQuery,
    Message,
}

impl UpdateType {
    pub const ALL: [Self; 2] = [Self::CallbackQuery, Self::Message];
}

pub trait TelegramTransport: Send + Sync {
    fn call<T: DeserializeOwned + Send>(
        &self,
        settings: &TelegramSettings,
        method: &str,
        payload: &Value,
    ) -> impl Future<Output = Result<T>> + Send;
}

pub trait TelegramDispatcher: Send + Sync {
    fn dispatch(
        &self,
        bot: BotIdentity,
        settings: &TelegramSettings,
        mode: TelegramMode,
        update: TelegramUpdate,
    ) -> impl Future<Output = ()> + Send;
}

#[derive(Clone, Copy)]
pub struct BotChat {
    pub bot: u64,
    pub chat: i64,
    pub user: i64,
}

#[derive(Clone, Copy)]
pub struct BotEvent<'a> {
    pub chat: BotChat,
    pub message: &'a TelegramMessage,
    pub callback: Option<&'a TelegramCallback>,
}

impl TelegramUpdate {
    pub fn event(&self, bot: BotIdentity) -> Option<BotEvent<'_>> {
        let (message, user) = if let Some(callback) = &self.callback_query {
            (callback.message.as_ref()?, callback.sender.id)
        } else {
            let message = self.message.as_ref()?;
            let user = message
                .sender
                .as_ref()
                .map_or(message.chat.id, |sender| sender.id);
            (message, user)
        };
        if message.chat.kind != ChatType::Private {
            return None;
        }
        Some(BotEvent {
            chat: BotChat {
                bot: bot.id,
                chat: message.chat.id,
                user,
            },
            message,
            callback: self.callback_query.as_ref(),
        })
    }
}
