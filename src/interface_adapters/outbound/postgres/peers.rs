use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use serde_json::{Map, Value};
use sqlx::{AssertSqlSafe, Postgres, QueryBuilder, types::Json};
use uuid::Uuid;

use super::{PostgresStore, listing::append_page};
use crate::entities::federation::{CollectionStatus, Peer, PeerTrust};
use crate::use_cases::federation::{
    PeerStore,
    collection::{FederationRuntime, FederationSettings, PeerCollections},
    management::{PeerManagement, RemovedPeer},
};
use crate::use_cases::pagination::{Page, Paged};

#[derive(sqlx::FromRow)]
struct PeerRow {
    uuid: Uuid,
    url: String,
    trust_status: String,
    instance_key_hash: Option<String>,
    relay_instance_key_hashes: Vec<String>,
    public_key: Option<Vec<u8>>,
    block_reason: Option<String>,
    last_ping: Option<f64>,
    last_collection_status: Option<String>,
    last_success_datetime: Option<NaiveDateTime>,
    last_attempt_datetime: Option<NaiveDateTime>,
    consecutive_success_count: i32,
    last_collection_error: Option<String>,
    state: Option<Json<Option<Map<String, Value>>>>,
    create_datetime: NaiveDateTime,
}

impl PeerRow {
    const COLUMNS: &str = "uuid, url, trust_status, instance_key_hash, relay_instance_key_hashes, public_key, block_reason, last_ping, last_collection_status,
            last_success_datetime, last_attempt_datetime, consecutive_success_count,
            last_collection_error, state, create_datetime";
    const ORDER: &str = " ORDER BY last_success_datetime DESC NULLS LAST, url ASC,uuid ASC";

    fn filter_list(query: &mut QueryBuilder<Postgres>, trust: &[String]) {
        query
            .push(" WHERE trust_status = ANY(")
            .push_bind(trust)
            .push("::text[])");
    }
}

impl TryFrom<PeerRow> for Peer {
    type Error = anyhow::Error;

    fn try_from(row: PeerRow) -> Result<Self> {
        let trust_status =
            PeerTrust::parse(&row.trust_status).context("Unknown peer trust status")?;
        let last_collection_status = row
            .last_collection_status
            .as_deref()
            .map(|status| CollectionStatus::parse(status).context("Unknown peer collection status"))
            .transpose()?;
        Ok(Peer {
            uuid: row.uuid,
            url: row.url,
            trust_status,
            instance_key_hash: row.instance_key_hash,
            relay_instance_key_hashes: row.relay_instance_key_hashes,
            public_key: row.public_key,
            block_reason: row.block_reason,
            last_collection_status,
            last_ping: row.last_ping,
            last_success_datetime: row.last_success_datetime.map(|time| time.and_utc()),
            last_attempt_datetime: row.last_attempt_datetime.map(|time| time.and_utc()),
            consecutive_success_count: row.consecutive_success_count,
            last_collection_error: row.last_collection_error,
            state: row.state.and_then(|state| state.0),
            create_datetime: row.create_datetime.and_utc(),
        })
    }
}

impl PeerStore for PostgresStore {
    async fn list(&self, trust: &[String], page: Page) -> Result<Paged<Peer>> {
        let mut transaction = self.read_snapshot().await?;
        let mut count = QueryBuilder::new("SELECT count(*) FROM peers");
        PeerRow::filter_list(&mut count, trust);
        let total_count = count
            .build_query_scalar()
            .fetch_one(&mut *transaction)
            .await?;
        let mut query = QueryBuilder::new("SELECT ");
        query.push(PeerRow::COLUMNS).push(" FROM peers");
        PeerRow::filter_list(&mut query, trust);
        query.push(PeerRow::ORDER);
        append_page(&mut query, page);
        let rows = query
            .build_query_as::<PeerRow>()
            .fetch_all(&mut *transaction)
            .await
            .context("Read peers")?;
        transaction.commit().await?;
        let items = rows
            .into_iter()
            .map(Peer::try_from)
            .collect::<Result<_>>()?;
        Ok(Paged { total_count, items })
    }

    async fn addresses(&self, page: Page) -> Result<Paged<String>> {
        let mut transaction = self.read_snapshot().await?;
        let total_count =
            sqlx::query_scalar("SELECT count(*) FROM peers WHERE url<>'' AND trust_status <> $1")
                .bind(PeerTrust::Blocking.as_wire())
                .fetch_one(&mut *transaction)
                .await?;
        let mut query =
            QueryBuilder::new("SELECT url FROM peers WHERE url<>'' AND trust_status <> ");
        query
            .push_bind(PeerTrust::Blocking.as_wire())
            .push(" ORDER BY url COLLATE \"C\" ASC");
        append_page(&mut query, page);
        let items = query
            .build_query_scalar()
            .fetch_all(&mut *transaction)
            .await
            .context("Read peer URLs")?;
        transaction.commit().await?;
        Ok(Paged { total_count, items })
    }
}

impl PeerManagement for PostgresStore {
    async fn find_peer(&self, uuid: Uuid) -> Result<Option<Peer>> {
        sqlx::query_as::<_, PeerRow>(AssertSqlSafe(format!(
            "SELECT {} FROM peers WHERE uuid = $1",
            PeerRow::COLUMNS
        )))
        .bind(uuid)
        .fetch_optional(&self.pool)
        .await?
        .map(Peer::try_from)
        .transpose()
    }

    async fn insert_peer(&self, peer: &Peer) -> Result<bool> {
        let inserted = sqlx::query(
            "INSERT INTO peers (uuid, url, trust_status, consecutive_success_count, create_datetime)
             SELECT $1,$2,$3,$4,$5 WHERE
                (SELECT count(*) FROM peers WHERE trust_status IN ('New','Pending'))<1024
             ON CONFLICT DO NOTHING",
        )
        .bind(peer.uuid)
        .bind(&peer.url)
        .bind(peer.trust_status.as_wire())
        .bind(peer.consecutive_success_count)
        .bind(peer.create_datetime.naive_utc())
        .execute(&self.pool)
        .await
        .context("Register peer")?;
        Ok(inserted.rows_affected() != 0)
    }

    async fn update_peer_trust(
        &self,
        uuid: Uuid,
        trust: PeerTrust,
        key: Option<&str>,
        reason: Option<&str>,
    ) -> Result<Option<Peer>> {
        sqlx::query_as::<_, PeerRow>(AssertSqlSafe(format!(
            "UPDATE peers SET trust_status=$2, block_reason=$3, next_poll_datetime=NULL,
              next_publication_datetime=NULL WHERE uuid=$1
              AND instance_key_hash IS NOT DISTINCT FROM $4
              AND ($2 <> 'Trust' OR trust_status='Pending')
              RETURNING {}",
            PeerRow::COLUMNS
        )))
        .bind(uuid)
        .bind(trust.as_wire())
        .bind(reason.filter(|_| trust == PeerTrust::Blocking))
        .bind(key)
        .fetch_optional(&self.pool)
        .await?
        .map(Peer::try_from)
        .transpose()
    }

    async fn remove_peer(&self, uuid: Uuid) -> Result<Option<RemovedPeer>> {
        Ok(self
            .delete_peers(Some(uuid))
            .await?
            .pop()
            .map(|instance_key_hash| RemovedPeer { instance_key_hash }))
    }
}

impl FederationRuntime for PostgresStore {
    async fn federation_settings(&self) -> Result<FederationSettings> {
        let enabled = sqlx::query_scalar(
            "SELECT pu_ff_federation_enable FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read federation settings")?;
        Ok(FederationSettings { enabled })
    }
}

impl PeerCollections for PostgresStore {
    async fn trusted_peers(&self) -> Result<Vec<Peer>> {
        let rows: Vec<PeerRow> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT {} FROM peers WHERE trust_status = $1{}",
            PeerRow::COLUMNS,
            PeerRow::ORDER,
        )))
        .bind(PeerTrust::Trust.as_wire())
        .fetch_all(&self.pool)
        .await
        .context("Read trusted peers")?;
        rows.into_iter().map(Peer::try_from).collect()
    }
}
