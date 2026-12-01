use anyhow::{Context, Result};
use redis::AsyncCommands;
use serde_json::json;

use super::connect;
use crate::interface_adapters::inbound::telegram::{
    protocol::BotChat,
    views::{BotState, BotStateKey},
};

pub struct RedisTelegramState(redis::Client);

impl RedisTelegramState {
    const TTL: u64 = 7 * 24 * 60 * 60;

    pub fn new(dsn: &str) -> Result<Self> {
        Ok(Self(redis::Client::open(dsn).context("Parse Redis URL")?))
    }

    fn key(chat: BotChat, part: BotStateKey) -> String {
        let name = match part {
            BotStateKey::SearchState => "default:state".to_owned(),
            BotStateKey::SearchData => "default:data".to_owned(),
            BotStateKey::Menu => "telegram_commands:data".to_owned(),
            BotStateKey::View(view, message) => {
                format!("telegram_view:{}:{message}:data", view.as_ref())
            }
        };
        format!("fsm:{}:{}:{}:{name}", chat.bot, chat.chat, chat.user)
    }
}

impl BotState for RedisTelegramState {
    async fn load(&self, chat: BotChat, key: BotStateKey) -> Result<Option<String>> {
        let mut connection = connect(&self.0).await?;
        connection
            .get(Self::key(chat, key))
            .await
            .context("Load Telegram state")
    }

    async fn store(&self, chat: BotChat, key: BotStateKey, value: String) -> Result<()> {
        let mut connection = connect(&self.0).await?;
        connection
            .set_ex(Self::key(chat, key), value, Self::TTL)
            .await
            .context("Store Telegram state")
    }

    async fn start_search(&self, chat: BotChat, state: &str, message: i64) -> Result<()> {
        let mut connection = connect(&self.0).await?;
        let data = json!({"message_id": message}).to_string();
        redis::pipe()
            .atomic()
            .set_ex(Self::key(chat, BotStateKey::SearchState), state, Self::TTL)
            .ignore()
            .set_ex(Self::key(chat, BotStateKey::SearchData), data, Self::TTL)
            .ignore()
            .query_async(&mut connection)
            .await
            .context("Start the Telegram search")
    }

    async fn clear_search(&self, chat: BotChat) -> Result<()> {
        let mut connection = connect(&self.0).await?;
        connection
            .del(&[
                Self::key(chat, BotStateKey::SearchState),
                Self::key(chat, BotStateKey::SearchData),
            ])
            .await
            .context("Clear Telegram search state")
    }
}
