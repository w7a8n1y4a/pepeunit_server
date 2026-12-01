use anyhow::{Context, Result};
use redis::AsyncCommands;
use serde::{Serialize, de::DeserializeOwned};

use super::connect;
use crate::use_cases::identity::grafana::{
    GrafanaGrants, GrafanaProfile, GrafanaTicket, GrafanaTickets, GrantKind,
};

#[derive(Clone)]
pub struct RedisGrafanaAccess(redis::Client);

impl RedisGrafanaAccess {
    const TICKET: &str = "grafana_ticket";

    pub fn new(dsn: &str) -> Result<Self> {
        Ok(Self(redis::Client::open(dsn).context("Parse Redis URL")?))
    }

    async fn put(&self, kind: &str, key: &str, document: impl Serialize, ttl: u64) -> Result<()> {
        let mut connection = connect(&self.0).await?;
        connection
            .set_ex(
                format!("{kind}:{key}"),
                serde_json::to_string(&document)?,
                ttl,
            )
            .await
            .context("Store Grafana authorization value")
    }

    async fn consume<T: DeserializeOwned>(&self, kind: &str, key: &str) -> Result<Option<T>> {
        let mut connection = connect(&self.0).await?;
        let raw: Option<String> = connection
            .get_del(format!("{kind}:{key}"))
            .await
            .context("Consume Grafana authorization value")?;
        raw.as_deref()
            .map(serde_json::from_str)
            .transpose()
            .context("Read Grafana authorization value")
    }
}

impl GrafanaTickets for RedisGrafanaAccess {
    async fn store_ticket(&self, key: &str, ticket: GrafanaTicket, ttl: u64) -> Result<()> {
        self.put(Self::TICKET, key, ticket, ttl).await
    }

    async fn redeem_ticket(&self, key: &str) -> Result<Option<GrafanaTicket>> {
        self.consume(Self::TICKET, key).await
    }
}

impl GrafanaGrants for RedisGrafanaAccess {
    async fn store_grant(
        &self,
        kind: GrantKind,
        key: &str,
        profile: GrafanaProfile,
        ttl: u64,
    ) -> Result<()> {
        self.put(kind.key(), key, profile, ttl).await
    }

    async fn take_grant(&self, kind: GrantKind, key: &str) -> Result<Option<GrafanaProfile>> {
        self.consume(kind.key(), key).await
    }
}
