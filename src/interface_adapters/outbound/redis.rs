pub mod broker_acl;
pub mod grafana;
pub mod notifications;
pub mod telegram_state;

use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use redis::{
    AsyncCommands, AsyncConnectionConfig,
    aio::MultiplexedConnection,
    streams::{StreamMaxlen, StreamRangeReply, StreamReadOptions, StreamReadReply},
};
use tokio::sync::OnceCell;
use uuid::Uuid;

use crate::use_cases::devices::unit_management::ProcessorNotifier;
use crate::use_cases::identity::login::PendingChallenges;
use crate::use_cases::identity::telegram::TelegramVerificationCodes;

#[derive(Clone)]
pub struct ProcessorReload {
    client: redis::Client,
    connection: Arc<ArcSwap<OnceCell<MultiplexedConnection>>>,
}

impl ProcessorReload {
    const RELOAD: &str = "reload";

    pub fn new(dsn: &str) -> Result<Self> {
        Ok(Self {
            client: redis::Client::open(dsn).context("Parse Redis URL")?,
            connection: Arc::default(),
        })
    }

    async fn send(&self) -> Result<()> {
        let mut retried = false;
        loop {
            let session = self.connection.load_full();
            let mut connection = session
                .get_or_try_init(|| connect(&self.client))
                .await?
                .clone();
            let appended: redis::RedisResult<String> = connection
                .xadd_maxlen(
                    ConfigurationSignals::STREAM,
                    StreamMaxlen::Approx(ConfigurationSignals::MAX_STREAM_LEN),
                    "*",
                    &[(Self::RELOAD, 1)],
                )
                .await;
            match appended {
                Ok(_) => return Ok(()),
                Err(error) if error.is_connection_dropped() => {
                    self.connection.compare_and_swap(&session, Arc::default());
                    if retried {
                        return Err(error.into());
                    }
                    retried = true;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}

impl ProcessorNotifier for ProcessorReload {
    async fn reload(&self) {
        if let Err(error) = self.send().await {
            tracing::warn!(%error, "Cannot notify DataPipe of a configuration change");
        }
    }
}

#[derive(Clone)]
pub struct RedisChallenges(redis::Client);

impl RedisChallenges {
    const KEY_PREFIX: &str = "user_auth_challenge";

    pub fn new(dsn: &str) -> Result<Self> {
        Ok(Self(redis::Client::open(dsn).context("Parse Redis URL")?))
    }
}

impl PendingChallenges for RedisChallenges {
    async fn put(&self, nonce: &str, uuid: Uuid, ttl_seconds: u64) -> Result<()> {
        let mut connection = connect(&self.0).await?;
        connection
            .set_ex(
                format!("{}:{nonce}", Self::KEY_PREFIX),
                uuid.to_string(),
                ttl_seconds,
            )
            .await
            .context("Store a one-time login challenge")
    }

    async fn take(&self, nonce: &str) -> Result<Option<String>> {
        let mut connection = connect(&self.0).await?;
        connection
            .get_del(format!("{}:{nonce}", Self::KEY_PREFIX))
            .await
            .context("Consume a one-time login challenge")
    }
}

#[derive(Clone)]
pub struct RedisTelegramLinks(redis::Client);

impl RedisTelegramLinks {
    const PREFIX: &str = "telegram_link";
    const CODE_BYTES: usize = 24;
    const LEGACY_LENGTH: usize = 8;

    pub fn new(dsn: &str) -> Result<Self> {
        Ok(Self(redis::Client::open(dsn).context("Parse Redis URL")?))
    }
}

impl TelegramVerificationCodes for RedisTelegramLinks {
    async fn issue_code(&self, user: Uuid, ttl_seconds: u64) -> Result<String> {
        let mut connection = connect(&self.0).await?;
        let user = user.to_string();
        loop {
            let mut bytes = [0; Self::CODE_BYTES];
            openssl::rand::rand_bytes(&mut bytes).context("Generate Telegram verification code")?;
            let code = URL_SAFE_NO_PAD.encode(bytes);
            let accepted: Option<String> = redis::cmd("SET")
                .arg(format!("{}:{code}", Self::PREFIX))
                .arg(&user)
                .arg("EX")
                .arg(ttl_seconds)
                .arg("NX")
                .query_async(&mut connection)
                .await
                .context("Store Telegram verification code")?;
            if accepted.is_some() {
                return Ok(code);
            }
        }
    }

    async fn take_code(&self, code: &str) -> Result<Option<String>> {
        let mut connection = connect(&self.0).await?;
        let value: Option<String> = connection
            .get_del(format!("{}:{code}", Self::PREFIX))
            .await
            .context("Consume Telegram verification code")?;
        if value.is_none()
            && code.len() == Self::LEGACY_LENGTH
            && code.bytes().all(|byte| byte.is_ascii_alphanumeric())
        {
            return connection
                .get_del(code)
                .await
                .context("Consume legacy Telegram verification code");
        }
        Ok(value)
    }
}

async fn connect(client: &redis::Client) -> Result<redis::aio::MultiplexedConnection> {
    const RESPONSE_TIMEOUT: Duration = Duration::from_secs(3);
    connect_with_timeout(client, RESPONSE_TIMEOUT).await
}

async fn connect_with_timeout(
    client: &redis::Client,
    timeout: Duration,
) -> Result<redis::aio::MultiplexedConnection> {
    const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
    let config = AsyncConnectionConfig::new()
        .set_connection_timeout(Some(CONNECT_TIMEOUT))
        .set_response_timeout(Some(timeout));
    client
        .get_multiplexed_async_connection_with_config(&config)
        .await
        .context("Connect to Redis")
}

pub struct ConfigurationSignals {
    connection: redis::aio::MultiplexedConnection,
    cursor: String,
}

impl ConfigurationSignals {
    const STREAM: &str = "backend_message_processor";
    const MAX_STREAM_LEN: usize = 8192;
    const START: &str = "0-0";
    const READ_SIZE: usize = 2048;
    const BLOCK_MILLIS: usize = 1000;
    pub async fn connect(dsn: &str) -> Result<Self> {
        let client = redis::Client::open(dsn).context("Parse Redis URL")?;
        let mut connection = connect(&client).await?;
        let last: StreamRangeReply = connection
            .xrevrange_count(Self::STREAM, "+", "-", 1)
            .await
            .context("Read latest MessageProcessor reload signal")?;
        let cursor = last
            .ids
            .into_iter()
            .next()
            .map_or_else(|| Self::START.to_owned(), |entry| entry.id);
        Ok(Self { connection, cursor })
    }

    pub async fn next(&mut self) -> Result<usize> {
        let options = StreamReadOptions::default()
            .block(Self::BLOCK_MILLIS)
            .count(Self::READ_SIZE);
        let messages: Option<StreamReadReply> = self
            .connection
            .xread_options(&[Self::STREAM], &[&self.cursor], &options)
            .await
            .context("Read MessageProcessor reload signals")?;
        let mut count = 0;
        if let Some(messages) = messages {
            for stream in messages.keys {
                count += stream.ids.len();
                if let Some(last) = stream.ids.into_iter().last() {
                    self.cursor = last.id;
                }
            }
        }
        Ok(count)
    }

    pub fn resume_from(&mut self, previous: &Self) {
        self.cursor.clone_from(&previous.cursor);
    }
}
