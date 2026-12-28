use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::protocol::{BotEvent, TelegramTransport};
use crate::entities::language::Language;
use crate::use_cases::identity::telegram::{MenuAccess, TelegramSettings};

#[derive(Serialize)]
#[serde(untagged)]
pub enum Button {
    Callback { text: String, callback_data: String },
    Link { text: String, url: String },
}

impl Button {
    pub fn callback(text: impl Into<String>, data: impl Into<String>) -> Self {
        Self::Callback {
            text: text.into(),
            callback_data: data.into(),
        }
    }

    pub fn link(text: impl Into<String>, url: impl Into<String>) -> Self {
        Self::Link {
            text: text.into(),
            url: url.into(),
        }
    }
}

#[derive(Default)]
pub struct BotReply {
    pub title: String,
    pub body: String,
    pub keyboard: Vec<Vec<Button>>,
    pub body_limit: Option<usize>,
}

#[derive(Clone, Copy)]
pub struct BotDisplay<'a> {
    pub settings: &'a TelegramSettings,
    pub language: Language,
}

pub struct Respond<'a, T> {
    pub api: &'a T,
    pub settings: &'a TelegramSettings,
    pub event: BotEvent<'a>,
    pub access: MenuAccess,
}

#[derive(Deserialize)]
struct SentMessage {
    message_id: i64,
}

impl<T: TelegramTransport> Respond<'_, T> {
    const MAX_CALLBACK_UNITS: usize = 200;

    pub fn display(&self) -> BotDisplay<'_> {
        BotDisplay {
            settings: self.settings,
            language: self.access.language,
        }
    }

    pub async fn reply(&self, reply: BotReply, edit: Option<i64>, send_new: bool) -> Result<i64> {
        let text = reply.render();
        let mut payload =
            json!({"chat_id": self.event.chat.chat, "text": text, "parse_mode": "HTML"});
        if !reply.keyboard.is_empty() {
            payload["reply_markup"] = json!({"inline_keyboard": reply.keyboard});
        }
        let edit = if !send_new && self.event.callback.is_some() {
            Some(self.event.message.message_id)
        } else {
            edit
        };
        if let Some(message) = edit {
            payload["message_id"] = message.into();
            let response = self
                .api
                .call::<Value>(self.settings, "editMessageText", &payload)
                .await;
            match response {
                Ok(_) => {
                    self.answer(None, false).await?;
                    return Ok(message);
                }
                Err(error) => {
                    let reason = error.to_string().to_ascii_lowercase();
                    if reason.contains("message is not modified") {
                        self.answer(None, false).await?;
                        return Ok(message);
                    }
                    if !(reason.contains("message to edit not found")
                        || reason.contains("message can't be edited"))
                    {
                        return Err(error);
                    }
                    payload
                        .as_object_mut()
                        .expect("Telegram message payload")
                        .remove("message_id");
                }
            }
        }
        let sent: SentMessage = self
            .api
            .call(self.settings, "sendMessage", &payload)
            .await?;
        self.answer(None, false).await?;
        Ok(sent.message_id)
    }

    pub async fn answer(&self, text: Option<&str>, alert: bool) -> Result<()> {
        let Some(callback) = self.event.callback else {
            return Ok(());
        };
        let payload = json!({
            "callback_query_id": callback.id,
            "text": text.filter(|text| !text.is_empty()).map(|text| BotReply::shorten(text, Self::MAX_CALLBACK_UNITS)),
            "show_alert": alert,
        });
        if let Err(error) = self
            .api
            .call::<bool>(self.settings, "answerCallbackQuery", &payload)
            .await
        {
            let reason = error.to_string().to_ascii_lowercase();
            if !reason.contains("query is too old") && !reason.contains("query id is invalid") {
                return Err(error);
            }
        }
        Ok(())
    }

    pub async fn expired(&self) -> Result<()> {
        self.answer(
            Some(self.access.language.text(
                "This menu has expired. Open it again from the command menu.",
                "Меню устарело. Откройте его заново из списка команд.",
            )),
            true,
        )
        .await
    }

    pub async fn error(&self, message: &str) -> Result<()> {
        if self.event.callback.is_some() {
            return self.answer(Some(message), true).await;
        }
        let payload = json!({"chat_id": self.event.chat.chat, "text": message});
        self.api
            .call::<Value>(self.settings, "sendMessage", &payload)
            .await?;
        Ok(())
    }
}

impl BotReply {
    const MAX_MESSAGE_UNITS: usize = 4096;

    pub fn body_budget(title: &str) -> usize {
        Self::MAX_MESSAGE_UNITS.saturating_sub(title.encode_utf16().count() + 1)
    }

    fn render(&self) -> String {
        let title = Self::shorten(&self.title, Self::MAX_MESSAGE_UNITS);
        let available = Self::body_budget(&title);
        let limit = self
            .body_limit
            .map_or(available, |limit| limit.min(available));
        let body = Self::shorten(&self.body, limit);
        let title = Self::escape(&title);
        if body.is_empty() {
            format!("<b>{title}</b>")
        } else {
            format!("<b>{title}</b>\n<pre>{}</pre>", Self::escape(&body))
        }
    }

    pub fn shorten(text: &str, limit: usize) -> String {
        if text.encode_utf16().count() <= limit {
            return text.to_owned();
        }
        if limit == 0 {
            return String::new();
        }
        let mut available = limit - 1;
        let mut excerpt = String::new();
        for letter in text.chars() {
            if available < letter.len_utf16() {
                break;
            }
            available -= letter.len_utf16();
            excerpt.push(letter);
        }
        excerpt.push('…');
        excerpt
    }

    pub(crate) fn escape(text: &str) -> String {
        let mut output = String::with_capacity(text.len());
        for character in text.chars() {
            match character {
                '&' => output.push_str("&amp;"),
                '<' => output.push_str("&lt;"),
                '>' => output.push_str("&gt;"),
                '"' => output.push_str("&quot;"),
                '\'' => output.push_str("&#x27;"),
                character => output.push(character),
            }
        }
        output
    }
}
