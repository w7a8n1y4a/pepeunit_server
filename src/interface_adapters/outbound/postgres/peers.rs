use anyhow::{Context, Result};
use chrono::{DateTime, NaiveDateTime, Utc};
use serde_json::{Map, Value};
use sqlx::{AssertSqlSafe, Postgres, QueryBuilder, Transaction, types::Json};
use uuid::Uuid;

use super::{PostgresStore, listing::append_page};
use crate::entities::federation::{CollectionStatus, Peer, PeerTrust};
use crate::use_cases::federation::{
    PeerStore,
    collection::{FederationRuntime, FederationSettings, PeerCollections},
    management::PeerManagement,
};
use crate::use_cases::pagination::{Page, Paged};

#[derive(sqlx::FromRow)]
struct PeerRow {
    uuid: Uuid,
    url: String,
    trust_status: String,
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
    const COLUMNS: &str = "uuid, url, trust_status, last_ping, last_collection_status,
            last_success_datetime, last_attempt_datetime, consecutive_success_count,
            last_collection_error, state, create_datetime";
    const ORDER: &str = " ORDER BY last_success_datetime DESC NULLS LAST, url ASC";

    fn filter_list(query: &mut QueryBuilder<Postgres>, trust: &[String]) {
        query
            .push(" WHERE trust_status = ANY(")
            .push_bind(trust)
            .push("::text[])");
    }

    async fn locked(
        transaction: &mut Transaction<'_, Postgres>,
        uuid: Uuid,
    ) -> Result<Option<Peer>> {
        sqlx::query_as::<_, Self>(AssertSqlSafe(format!(
            "SELECT {} FROM peers WHERE uuid = $1 FOR UPDATE",
            Self::COLUMNS
        )))
        .bind(uuid)
        .fetch_optional(&mut **transaction)
        .await?
        .map(Peer::try_from)
        .transpose()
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
        let total_count = sqlx::query_scalar("SELECT count(*) FROM peers WHERE trust_status <> $1")
            .bind(PeerTrust::Blocking.as_wire())
            .fetch_one(&mut *transaction)
            .await?;
        let mut query = QueryBuilder::new("SELECT url FROM peers WHERE trust_status <> ");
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
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT (url) DO NOTHING",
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

    async fn update_peer_trust(&self, uuid: Uuid, trust: PeerTrust) -> Result<Option<Peer>> {
        let mut transaction = self.pool.begin().await?;
        let Some(mut peer) = PeerRow::locked(&mut transaction, uuid).await? else {
            return Ok(None);
        };
        peer.change_trust(trust);
        sqlx::query(
            "UPDATE peers SET trust_status = $2, last_collection_status = $3,
                    last_ping = $4, last_collection_error = $5 WHERE uuid = $1",
        )
        .bind(uuid)
        .bind(peer.trust_status.as_wire())
        .bind(peer.last_collection_status.map(CollectionStatus::as_wire))
        .bind(peer.last_ping)
        .bind(&peer.last_collection_error)
        .execute(&mut *transaction)
        .await
        .context("Change peer trust")?;
        transaction.commit().await?;
        Ok(Some(peer))
    }

    async fn remove_peer(&self, uuid: Uuid) -> Result<bool> {
        let removed = sqlx::query("DELETE FROM peers WHERE uuid = $1")
            .bind(uuid)
            .execute(&self.pool)
            .await
            .context("Delete peer")?;
        Ok(removed.rows_affected() != 0)
    }
}

impl FederationRuntime for PostgresStore {
    async fn federation_settings(&self) -> Result<FederationSettings> {
        let (enabled, maximum_page, maximum_bytes, retention_days): (bool, i32, i32, i32) =
            sqlx::query_as(
                "SELECT pu_ff_federation_enable, pu_instance_max_pagination_size,
                    pu_instance_max_state_size, pu_instance_retention_days FROM instance_settings
             WHERE uuid = $1",
            )
            .bind(Self::SETTINGS_UUID)
            .fetch_one(&self.pool)
            .await
            .context("Read federation settings")?;
        Ok(FederationSettings {
            enabled,
            maximum_page,
            maximum_bytes: maximum_bytes
                .try_into()
                .context("Invalid peer response size limit")?,
            retention_days,
        })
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

    async fn begin_peer_collection(&self, uuid: Uuid, at: DateTime<Utc>) -> Result<Option<Peer>> {
        let mut transaction = self.pool.begin().await?;
        let Some(mut peer) = PeerRow::locked(&mut transaction, uuid).await? else {
            return Ok(None);
        };
        if peer.trust_status != PeerTrust::Trust {
            return Ok(None);
        }
        peer.begin_collection(at);
        sqlx::query(
            "UPDATE peers SET last_attempt_datetime = $2, last_collection_error = $3
             WHERE uuid = $1",
        )
        .bind(uuid)
        .bind(peer.last_attempt_datetime.map(|time| time.naive_utc()))
        .bind(&peer.last_collection_error)
        .execute(&mut *transaction)
        .await
        .context("Start peer collection")?;
        transaction.commit().await?;
        Ok(Some(peer))
    }

    async fn store_peer_collection(&self, peer: &Peer) -> Result<bool> {
        let saved = sqlx::query(
            "UPDATE peers SET last_ping = $4, last_collection_status = $5,
                    last_success_datetime = $6, consecutive_success_count = $7,
                    last_collection_error = $8, state = $9
             WHERE uuid = $1 AND trust_status = $2 AND last_attempt_datetime = $3",
        )
        .bind(peer.uuid)
        .bind(peer.trust_status.as_wire())
        .bind(peer.last_attempt_datetime.map(|time| time.naive_utc()))
        .bind(peer.last_ping)
        .bind(peer.last_collection_status.map(CollectionStatus::as_wire))
        .bind(peer.last_success_datetime.map(|time| time.naive_utc()))
        .bind(peer.consecutive_success_count)
        .bind(&peer.last_collection_error)
        .bind(Json(&peer.state))
        .execute(&self.pool)
        .await
        .context("Store peer collection outcome")?;
        Ok(saved.rows_affected() != 0)
    }

    async fn remove_stale_peer(&self, peer: &Peer) -> Result<()> {
        sqlx::query(
            "DELETE FROM peers WHERE uuid = $1 AND trust_status = $2
                    AND last_attempt_datetime = $3 AND last_collection_status = $4",
        )
        .bind(peer.uuid)
        .bind(PeerTrust::Trust.as_wire())
        .bind(peer.last_attempt_datetime.map(|time| time.naive_utc()))
        .bind(peer.last_collection_status.map(CollectionStatus::as_wire))
        .execute(&self.pool)
        .await
        .context("Delete stale peer after collection")?;
        Ok(())
    }
}
