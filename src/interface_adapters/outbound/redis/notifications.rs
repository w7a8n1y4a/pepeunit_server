use std::{collections::VecDeque, time::Duration};

use anyhow::{Context, Result};
use redis::{
    AsyncCommands,
    aio::MultiplexedConnection,
    streams::{StreamId, StreamMaxlen, StreamRangeReply, StreamReadOptions, StreamReadReply},
};
use uuid::Uuid;

use super::{connect, connect_with_timeout};
use crate::entities::notifications::NotificationMessage;
use crate::use_cases::notifications::delivery::NotificationPublisher;
use crate::use_cases::notifications::{NotificationCursor, NotificationStream};

#[derive(Clone)]
pub struct RedisNotifications(redis::Client);

pub struct Feed {
    connection: MultiplexedConnection,
    key: String,
    cursor: String,
    pending: VecDeque<StreamId>,
}

impl RedisNotifications {
    const PREFIX: &str = "notification_user:";
    const FIELD: &str = "data";

    pub fn new(dsn: &str) -> Result<Self> {
        Ok(Self(redis::Client::open(dsn).context("Parse Redis URL")?))
    }
}

impl NotificationPublisher for RedisNotifications {
    async fn publish(&self, notices: Vec<NotificationMessage>, maxlen: usize) -> Result<()> {
        let mut connection = connect(&self.0).await?;
        for notice in notices {
            let key = format!("{}{}", Self::PREFIX, notice.user_uuid);
            let body = serde_json::to_vec(&notice).context("Encode published notification")?;
            let result: redis::RedisResult<String> = connection
                .xadd_maxlen(
                    key,
                    StreamMaxlen::Approx(maxlen),
                    "*",
                    &[(Self::FIELD, body)],
                )
                .await;
            if let Err(error) = result {
                tracing::error!(uuid = %notice.uuid, %error, "Cannot publish notification to Redis stream");
            }
        }
        Ok(())
    }
}

impl NotificationStream for RedisNotifications {
    type Cursor = Feed;

    async fn subscribe(&self, user: Uuid, timeout: Duration) -> Result<Feed> {
        let mut connection = connect_with_timeout(&self.0, timeout).await?;
        let key = format!("{}{user}", Self::PREFIX);
        let latest: StreamRangeReply = connection
            .xrevrange_count(&key, "+", "-", 1)
            .await
            .context("Read latest notification ID")?;
        let cursor = latest
            .ids
            .into_iter()
            .next()
            .map_or_else(|| "0-0".into(), |entry| entry.id);
        Ok(Feed {
            connection,
            key,
            cursor,
            pending: VecDeque::new(),
        })
    }
}

impl NotificationCursor for Feed {
    async fn next(&mut self) -> Result<Option<NotificationMessage>> {
        const READ_COUNT: usize = 20;
        const BLOCK_MILLIS: usize = 5000;
        if self.pending.is_empty() {
            let options = StreamReadOptions::default()
                .block(BLOCK_MILLIS)
                .count(READ_COUNT);
            let response: Option<StreamReadReply> = self
                .connection
                .xread_options(&[&self.key], &[&self.cursor], &options)
                .await
                .context("Read notifications from Redis")?;
            self.pending.extend(
                response
                    .into_iter()
                    .flat_map(|reply| reply.keys)
                    .flat_map(|stream| stream.ids),
            );
        }
        let Some(entry) = self.pending.pop_front() else {
            return Ok(None);
        };
        let data: Vec<u8> = entry
            .get(RedisNotifications::FIELD)
            .context("Missing notification data")?;
        self.cursor = entry.id;
        let message =
            serde_json::from_slice(&data).context("Decode notification stream message")?;
        Ok(Some(message))
    }
}
