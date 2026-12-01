use std::{
    collections::{HashMap, VecDeque},
    time::Duration,
};

use anyhow::Result;
use serde_json::json;
use tokio::{sync::mpsc, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::interface_adapters::outbound::{
    postgres::PostgresStore,
    telegram::{TelegramApi, TelegramFailure},
};
use crate::use_cases::{
    identity::telegram::{TelegramRuntime, TelegramSettings},
    notifications::delivery::{TelegramAlertLimits, TelegramAlerts},
};

pub(super) struct TelegramAlertQueue {
    sender: mpsc::Sender<Alert>,
    shutdown: CancellationToken,
}

pub(super) struct Alert {
    chat: String,
    text: String,
}

pub(super) struct AlertDelivery {
    pub store: PostgresStore,
    pub api: TelegramApi<PostgresStore>,
}

#[derive(Default)]
struct WaitingAlerts {
    chats: HashMap<String, VecDeque<String>>,
    turns: VecDeque<String>,
    last_per_chat: HashMap<String, Instant>,
    last_sent: Option<Instant>,
    pending: usize,
}

impl TelegramAlertQueue {
    const CAPACITY: usize = 4_096;

    pub fn new(shutdown: CancellationToken) -> (Self, mpsc::Receiver<Alert>) {
        let (sender, receiver) = mpsc::channel(Self::CAPACITY);
        (Self { sender, shutdown }, receiver)
    }
}

impl TelegramAlerts for TelegramAlertQueue {
    async fn enqueue(&self, chat: String, text: String) {
        if text.is_empty() {
            return;
        }
        tokio::select! {
            () = self.shutdown.cancelled() => {}
            _ = self.sender.send(Alert { chat, text }) => {}
        }
    }
}

impl AlertDelivery {
    const CONFIG_RETRY: Duration = Duration::from_secs(5);

    pub async fn run(&self, mut alerts: mpsc::Receiver<Alert>) {
        let mut waiting = WaitingAlerts::default();
        loop {
            if waiting.pending == 0 {
                let Some(alert) = alerts.recv().await else {
                    return;
                };
                waiting.push(alert);
            }
            if let Err(error) = self.deliver(&mut waiting, &mut alerts).await {
                tracing::warn!(%error, "Cannot configure Telegram alert delivery");
                tokio::time::sleep(Self::CONFIG_RETRY).await;
            }
        }
    }

    async fn deliver(
        &self,
        waiting: &mut WaitingAlerts,
        alerts: &mut mpsc::Receiver<Alert>,
    ) -> Result<()> {
        let settings = self.store.telegram_settings().await?;
        if !settings.enabled || !settings.notifications || settings.token.is_empty() {
            waiting.clear();
            return Ok(());
        }
        let rates = self.store.telegram_alert_limits().await?;
        let now = Instant::now();
        if let Some(alert) = waiting.ready(now, &rates) {
            let unavailable = self.send(&settings, &alert, rates.maximum_text).await;
            if unavailable {
                waiting.forget(&alert.chat);
            }
            let sent_at = Instant::now();
            waiting.last_per_chat.insert(alert.chat, sent_at);
            waiting.last_sent = Some(sent_at);
            return Ok(());
        }
        let delay = waiting.delay(now, &rates);
        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            Some(alert) = alerts.recv(), if waiting.pending < TelegramAlertQueue::CAPACITY => waiting.push(alert),
        }
        Ok(())
    }

    async fn send(&self, settings: &TelegramSettings, alert: &Alert, limit: usize) -> bool {
        let text: String = alert.text.chars().take(limit).collect();
        let payload = json!({"chat_id": alert.chat, "text": text});
        loop {
            match self
                .api
                .call::<serde_json::Value>(settings, "sendMessage", &payload)
                .await
            {
                Ok(_) => return false,
                Err(error) => {
                    let failure = error.downcast_ref::<TelegramFailure>();
                    if let Some(delay) = failure.and_then(|failure| failure.retry_after) {
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    tracing::warn!(chat = %alert.chat, %error, "Cannot send Telegram alert");
                    return failure.is_some_and(TelegramFailure::chat_unavailable);
                }
            }
        }
    }
}

impl WaitingAlerts {
    fn push(&mut self, alert: Alert) {
        let queue = self.chats.entry(alert.chat.clone()).or_insert_with(|| {
            self.turns.push_back(alert.chat);
            VecDeque::new()
        });
        queue.push_back(alert.text);
        self.pending += 1;
    }

    fn clear(&mut self) {
        self.chats.clear();
        self.turns.clear();
        self.pending = 0;
    }

    fn forget(&mut self, chat: &str) {
        if let Some(messages) = self.chats.remove(chat) {
            self.pending -= messages.len();
            self.turns.retain(|waiting| waiting != chat);
        }
    }

    fn ready(&mut self, now: Instant, limits: &TelegramAlertLimits) -> Option<Alert> {
        if !Self::wait(now, self.last_sent, limits.instance_interval).is_zero() {
            return None;
        }
        for _ in 0..self.turns.len() {
            let chat = self.turns.pop_front()?;
            let last = self.last_per_chat.get(&chat).copied();
            if !Self::wait(now, last, limits.chat_interval).is_zero() {
                self.turns.push_back(chat);
                continue;
            }
            let queue = self
                .chats
                .get_mut(&chat)
                .expect("Alert chat waiting its turn");
            let text = queue.pop_front().expect("Alert chat has pending messages");
            if queue.is_empty() {
                self.chats.remove(&chat);
            } else {
                self.turns.push_back(chat.clone());
            }
            self.pending -= 1;
            return Some(Alert { chat, text });
        }
        None
    }

    fn delay(&self, now: Instant, limits: &TelegramAlertLimits) -> Duration {
        let chat_wait = self
            .turns
            .iter()
            .map(|chat| {
                Self::wait(
                    now,
                    self.last_per_chat.get(chat).copied(),
                    limits.chat_interval,
                )
            })
            .min()
            .unwrap_or_default();
        chat_wait.max(Self::wait(now, self.last_sent, limits.instance_interval))
    }

    fn wait(now: Instant, previous: Option<Instant>, gap: Duration) -> Duration {
        previous.map_or(Duration::ZERO, |previous| {
            (previous + gap).saturating_duration_since(now)
        })
    }
}
