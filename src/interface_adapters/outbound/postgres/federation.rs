use super::{PostgresStore, users::user_hash_pattern};
use crate::entities::{federation::PeerTrust, notifications::ActivityNotice};
use crate::use_cases::federation::management::PeerCandidate;
use crate::use_cases::federation::protocol::{Command, Search, Timing};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, types::Json};
use uuid::Uuid;

#[derive(Clone, Debug, sqlx::FromRow)]
pub(crate) struct EndpointPeer {
    pub uuid: Uuid,
    pub url: String,
    pub instance_key_hash: Option<String>,
    pub public_key: Option<Vec<u8>>,
    pub trust_status: String,
    pub relay_instance_key_hashes: Vec<String>,
    pub supported_protocol_versions: Vec<String>,
    pub needs_schedule: bool,
    pub poll_due: bool,
    pub publish_due: bool,
    pub fresh: bool,
}

impl EndpointPeer {
    const SELECT:&'static str="SELECT uuid,url,instance_key_hash,public_key,trust_status,relay_instance_key_hashes,supported_protocol_versions,
        next_publication_datetime IS NULL AS needs_schedule,
        COALESCE(next_poll_datetime<=now(),true) AS poll_due, COALESCE(next_publication_datetime<=now(),false) AS publish_due,
        coalesce(state#>>'{time,instance_datetime}' IS NOT NULL AND last_success_datetime>=date_trunc('hour',now() AT TIME ZONE 'UTC'),false) AS fresh FROM peers";
    pub fn trusted(&self) -> bool {
        self.trust_status == "Trust"
            && self.public_key.is_some()
            && self.instance_key_hash.is_some()
    }
    pub fn hash(&self) -> Result<&str> {
        self.instance_key_hash
            .as_deref()
            .context("InstanceKeyRequired")
    }
}

impl PostgresStore {
    pub(crate) async fn federation_timing(&self) -> Result<Timing> {
        let (enabled,grpc_timeout,unit_io_ttl,ntp_tolerance,federation_publication_interval):(bool,f64,f64,f64,f64)=
          sqlx::query_as("SELECT pu_ff_federation_enable,pu_instance_grpc_timeout,pu_instance_unit_io_ttl,pu_instance_ntp_tolerance,pu_instance_federation_publication_interval FROM instance_settings WHERE uuid=$1")
          .bind(Self::SETTINGS_UUID).fetch_one(&self.pool).await?;
        Ok(Timing {
            enabled,
            grpc_timeout,
            unit_io_ttl,
            ntp_tolerance,
            federation_publication_interval,
        })
    }

    pub(crate) async fn endpoints(&self) -> Result<Vec<EndpointPeer>> {
        Ok(sqlx::query_as(EndpointPeer::SELECT)
            .fetch_all(&self.pool)
            .await?)
    }
    pub(crate) async fn endpoint(&self, hash: &str) -> Result<Option<EndpointPeer>> {
        Ok(sqlx::query_as(AssertSqlSafe(format!(
            "{} WHERE instance_key_hash=$1",
            EndpointPeer::SELECT
        )))
        .bind(hash)
        .fetch_optional(&self.pool)
        .await?)
    }
    pub(crate) async fn endpoint_by_uuid(&self, uuid: Uuid) -> Result<Option<EndpointPeer>> {
        Ok(sqlx::query_as(AssertSqlSafe(format!(
            "{} WHERE uuid=$1",
            EndpointPeer::SELECT
        )))
        .bind(uuid)
        .fetch_optional(&self.pool)
        .await?)
    }
    pub(crate) async fn add_candidate(
        &self,
        url: &str,
        hash: &str,
        relays: &[String],
    ) -> Result<bool> {
        let peer = PeerCandidate {
            url: url.to_owned(),
            hash,
            relays: relays.iter().map(String::as_str).collect(),
        };
        Ok(self.add_candidates(&[peer]).await? == 1)
    }

    pub(crate) async fn add_candidates(&self, peers: &[PeerCandidate<'_>]) -> Result<u64> {
        if peers.is_empty() {
            return Ok(0);
        }
        let result = sqlx::query(
            "INSERT INTO peers(uuid, url, trust_status, instance_key_hash, relay_instance_key_hashes, consecutive_success_count, create_datetime)
             SELECT gen_random_uuid(), c.url, 'New', c.hash, c.relays, 0, now() AT TIME ZONE 'UTC'
             FROM jsonb_to_recordset($1) AS c(url text, hash text, relays text[])
             WHERE EXISTS (SELECT 1 FROM instance_settings WHERE pu_ff_federation_enable)
               AND NOT EXISTS (SELECT 1 FROM peers p WHERE p.instance_key_hash = c.hash)
               AND (c.url = '' OR NOT EXISTS (SELECT 1 FROM peers p WHERE p.url = c.url AND p.url <> ''))
             LIMIT (SELECT greatest(0, 1024 - count(*)) FROM peers WHERE trust_status IN ('New','Pending'))
             ON CONFLICT DO NOTHING"
        ).bind(Json(peers)).execute(&self.pool).await?;
        Ok(result.rows_affected())
    }

    pub(crate) async fn verified_endpoint(
        &self,
        peer: &EndpointPeer,
        deprecated: &[String],
        ping: f64,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let hash = peer.hash()?;
        let key = peer.public_key.as_deref().context("InstanceKeyRequired")?;
        let old: EndpointPeer = sqlx::query_as(AssertSqlSafe(format!(
            "{} WHERE uuid=$1 FOR UPDATE",
            EndpointPeer::SELECT
        )))
        .bind(peer.uuid)
        .fetch_optional(&mut *tx)
        .await?
        .context("PeerNotFound")?;
        ensure!(old.trust_status != "Blocked", "PeerTrustRequired");
        ensure!(
            old.instance_key_hash.as_deref().is_none_or(|v| v == hash)
                && old.public_key.as_deref().is_none_or(|v| v == key),
            "PeerKeyMismatch"
        );
        ensure!(
            old.url == peer.url || old.public_key.is_some(),
            "InvalidPeerUrl"
        );
        sqlx::query("UPDATE peers SET instance_key_hash=$2,public_key=$3,url=$4,relay_instance_key_hashes=$5,
                trust_status=CASE WHEN trust_status='New' THEN 'Pending' ELSE trust_status END,
                supported_protocol_versions=CASE WHEN trust_status='Trust' THEN supported_protocol_versions ELSE $6 END,
                deprecated_protocol_versions=CASE WHEN trust_status='Trust' THEN deprecated_protocol_versions ELSE $7 END,
                last_collection_status=CASE WHEN trust_status='Trust' THEN last_collection_status ELSE 'Success' END,
                last_collection_error=CASE WHEN trust_status='Trust' THEN last_collection_error ELSE NULL END,
                last_success_datetime=CASE WHEN trust_status='Trust' THEN last_success_datetime ELSE NULL END,
                last_ping=CASE WHEN trust_status='Trust' THEN last_ping ELSE $8 END,
                next_poll_datetime=CASE WHEN trust_status='Trust' THEN next_poll_datetime ELSE now()+interval '1 day' * (0.5+random()/2) END
                WHERE uuid=$1").bind(old.uuid).bind(hash).bind(key).bind(&peer.url).bind(&peer.relay_instance_key_hashes)
                .bind(&peer.supported_protocol_versions).bind(deprecated).bind(ping).execute(&mut *tx).await?;
        if old.trust_status == PeerTrust::New.as_wire() {
            sqlx::query(
                "INSERT INTO notifications(uuid, create_datetime, type, data, user_uuid, is_processed, is_read)
                 SELECT gen_random_uuid(), now() AT TIME ZONE 'UTC', $1,
                        jsonb_build_object('instance_key_hash', $2::text, 'url', $3::text), uuid, false, false
                 FROM users WHERE role = 'Owner' AND status = 'Active'",
            )
            .bind(ActivityNotice::FederationPending.as_wire())
            .bind(hash)
            .bind(&peer.url)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn reset_sessions(&self, own_url: &str) -> Result<()> {
        sqlx::query("UPDATE peers SET next_poll_datetime=NULL WHERE trust_status='Trust' AND next_poll_datetime IS NOT NULL").execute(&self.pool).await?;
        sqlx::query(
            "DELETE FROM peers WHERE url=$1 AND instance_key_hash IS NULL AND trust_status='New'",
        )
        .bind(own_url)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
    pub(crate) async fn schedule_publication(&self, uuid: Uuid, period: f64) -> Result<bool> {
        let scheduled = sqlx::query(
            "UPDATE peers SET next_publication_datetime=now()+interval '1 second' * ($2::float8*random())
             WHERE uuid=$1 AND trust_status='Trust' AND next_publication_datetime IS NULL",
        )
        .bind(uuid)
        .bind(period)
        .execute(&self.pool)
        .await?;
        Ok(scheduled.rows_affected() == 1)
    }
    pub(crate) async fn suspended(&self, who: &str) -> Result<()> {
        sqlx::query("UPDATE peers SET trust_status='Pending',next_publication_datetime=NULL WHERE instance_key_hash=$1 AND trust_status='Trust'")
         .bind(who).execute(&self.pool).await?;
        Ok(())
    }
    pub(crate) async fn claim_publication(&self, uuid: Uuid, period: f64) -> Result<bool> {
        Ok(sqlx::query("UPDATE peers SET next_publication_datetime=next_publication_datetime+
           (1+floor(EXTRACT(epoch FROM (now()-next_publication_datetime))/$2::float8))*$2::float8*interval '1 second'
           WHERE uuid=$1 AND next_publication_datetime<=now() AND trust_status='Trust'")
            .bind(uuid).bind(period).execute(&self.pool).await?.rows_affected()>0)
    }
    pub(crate) async fn reschedule(&self, seconds: f64) -> Result<()> {
        sqlx::query("UPDATE peers SET next_publication_datetime=now()+random()*$1::float8*interval '1 second'
           WHERE next_publication_datetime IS NOT NULL AND url<>'' AND trust_status='Trust'").bind(seconds).execute(&self.pool).await?;
        Ok(())
    }
    pub(crate) async fn attempted(&self, id: Uuid, manual: bool) -> Result<()> {
        sqlx::query("UPDATE peers SET last_attempt_datetime=now() AT TIME ZONE 'UTC',next_poll_datetime=
            CASE WHEN $2 THEN next_poll_datetime WHEN trust_status='Pending' THEN now()+interval '1 day'
            ELSE date_trunc('hour',now())+interval '1 hour'*(1+random()) END WHERE uuid=$1")
            .bind(id).bind(manual).execute(&self.pool).await?;
        Ok(())
    }
    pub(crate) async fn collection_failed(&self, id: Uuid, error: &str) -> Result<()> {
        sqlx::query("UPDATE peers SET last_ping=NULL,consecutive_success_count=0,last_collection_status=CASE WHEN $2='RequestTimeout' THEN 'Timeout' ELSE 'Error' END,
             last_collection_error=left($2,256) WHERE uuid=$1 AND trust_status<>'Blocked'").bind(id).bind(error).execute(&self.pool).await?;
        Ok(())
    }
    pub(crate) async fn set_card(
        &self,
        hash: &str,
        card: Value,
        ping: Option<f64>,
    ) -> Result<bool> {
        let v: Vec<String> =
            serde_json::from_value(card["instance"]["supported_protocol_versions"].clone())?;
        let d: Vec<String> =
            serde_json::from_value(card["instance"]["deprecated_protocol_versions"].clone())?;
        Ok(sqlx::query("UPDATE peers SET state=$2,last_collection_status='Success',last_collection_error=NULL,
                last_success_datetime=now() AT TIME ZONE 'UTC',last_ping=coalesce($3,last_ping),consecutive_success_count=consecutive_success_count+1,
                supported_protocol_versions=$4, deprecated_protocol_versions=$5
                WHERE instance_key_hash=$1 AND trust_status='Trust' AND (state#>>'{time,instance_datetime}' IS NULL OR
                  (state#>>'{time,instance_datetime}')::timestamptz < ($2::jsonb#>>'{time,instance_datetime}')::timestamptz)")
            .bind(hash).bind(Json(card)).bind(ping).bind(v).bind(d).execute(&self.pool).await?.rows_affected()>0)
    }
    pub(crate) async fn expire_peers(&self) -> Result<Vec<String>> {
        Ok(self
            .delete_peers(None)
            .await?
            .into_iter()
            .flatten()
            .collect())
    }

    pub(super) async fn delete_peers(
        &self,
        requested: Option<Uuid>,
    ) -> Result<Vec<Option<String>>> {
        sqlx::query_scalar(
            "WITH removed AS (
                DELETE FROM peers WHERE uuid = $1 OR (
                    $1 IS NULL AND trust_status <> 'Blocked' AND
                    COALESCE(CASE WHEN trust_status = 'Trust' THEN last_success_datetime END, create_datetime)
                        <= (now() AT TIME ZONE 'UTC') - interval '72 hours'
                ) RETURNING uuid, instance_key_hash
            ), lost AS (
                SELECT instance_key_hash AS hash FROM removed WHERE instance_key_hash IS NOT NULL
            ), touched AS (
                UPDATE peers p SET relay_instance_key_hashes = ARRAY(
                    SELECT relay FROM unnest(p.relay_instance_key_hashes) WITH ORDINALITY AS r(relay, pos)
                    WHERE relay NOT IN (SELECT hash FROM lost) ORDER BY pos
                )
                WHERE EXISTS (SELECT 1 FROM lost)
                  AND p.relay_instance_key_hashes && ARRAY(SELECT hash FROM lost)
                  AND p.uuid NOT IN (SELECT uuid FROM removed)
                RETURNING instance_key_hash, relay_instance_key_hashes
            ), unreachable AS (
                SELECT hash FROM lost UNION ALL
                SELECT instance_key_hash FROM touched t WHERE NOT EXISTS (
                    SELECT 1 FROM peers p WHERE p.trust_status = 'Trust'
                    AND p.instance_key_hash = ANY(t.relay_instance_key_hashes)
                )
            ), closed AS (
                UPDATE links SET status = 'Deleted' WHERE status IN ('Pending','Active')
                  AND remote_instance_key_hash IN (SELECT hash FROM unreachable)
            )
            SELECT instance_key_hash FROM removed"
        )
        .bind(requested)
        .fetch_all(&self.pool)
        .await
        .context("Remove peers and close unreachable links")
    }

    const LOCAL_COUNTERS: &'static str = "SELECT
        (SELECT count(*) FROM users) AS user_count,
        (SELECT count(*) FROM repo) AS repo_count,
        (SELECT count(*) FROM units) AS unit_count,
        (SELECT count(*) FROM units_io) AS unit_io_count,
        count(*) FILTER (WHERE remote_instance_key_hash IS NULL AND (status IS NULL OR status='Active')) AS internal_link_count,
        count(*) FILTER (WHERE remote_instance_key_hash IS NOT NULL AND status='Active') AS external_link_count
        FROM links";

    pub(crate) async fn local_counters(&self) -> Result<Value> {
        let sql = format!(
            "SELECT to_jsonb(counters) || jsonb_build_object('trust_peer_count',
                (SELECT count(*) FROM peers WHERE trust_status='Trust'))
             FROM ({}) counters",
            Self::LOCAL_COUNTERS
        );
        Ok(sqlx::query_scalar::<_, Json<Value>>(AssertSqlSafe(sql))
            .fetch_one(&self.pool)
            .await?
            .0)
    }

    pub(crate) async fn federated_totals(&self, moderator: bool, own: &str) -> Result<Value> {
        let sql = format!(
            "WITH known AS (
                SELECT trust_status, CASE WHEN trust_status='Trust' THEN state->'state' END AS counts
                FROM peers WHERE ($1 OR trust_status<>'Blocked') AND instance_key_hash IS DISTINCT FROM $2
             ), remote AS (
                SELECT count(*) AS total_count,
                    count(*) FILTER (WHERE trust_status='Trust') AS trust_count,
                    count(*) FILTER (WHERE trust_status='New') AS new_count,
                    count(*) FILTER (WHERE trust_status='Pending') AS pending_count,
                    count(*) FILTER (WHERE trust_status='Blocked') AS blocked_count,
                    coalesce(sum((counts->>'user_count')::bigint),0) AS user_count,
                    coalesce(sum((counts->>'unit_count')::bigint),0) AS unit_count,
                    coalesce(sum((counts->>'unit_io_count')::bigint),0) AS unit_io_count
                FROM known
             )
             SELECT to_jsonb(summary) FROM (
                SELECT r.total_count,r.trust_count,r.new_count,r.pending_count,r.blocked_count,
                    l.user_count + r.user_count AS user_count,
                    l.unit_count + r.unit_count AS unit_count,
                    l.unit_io_count + r.unit_io_count AS unit_io_count,
                    l.repo_count,l.internal_link_count,l.external_link_count
                FROM ({}) l CROSS JOIN remote r
             ) summary",
            Self::LOCAL_COUNTERS
        );
        Ok(sqlx::query_scalar::<_, Json<Value>>(AssertSqlSafe(sql))
            .bind(moderator)
            .bind(own)
            .fetch_one(&self.pool)
            .await?
            .0)
    }
    pub(crate) async fn federation_list(
        &self,
        command: Command,
        who: &str,
        until: Option<DateTime<Utc>>,
        keys: Option<&[String]>,
    ) -> Result<Vec<Value>> {
        let rows: Vec<Json<Value>>=match command {
            Command::ListPeers=>sqlx::query_scalar("SELECT jsonb_strip_nulls(jsonb_build_object('instance_key_hash',instance_key_hash,
                'url',NULLIF(url,''),'relay_instance_key_hashes',CASE WHEN url='' THEN relay_instance_key_hashes END))
                FROM peers WHERE trust_status='Trust' AND public_key IS NOT NULL AND instance_key_hash<>$1
                AND ($2::text[] IS NULL OR instance_key_hash = ANY($2))
                AND (url<>'' OR cardinality(relay_instance_key_hashes)>0) ORDER BY instance_key_hash COLLATE \"C\"")
                .bind(who).bind(keys).fetch_all(&self.pool).await?,
            Command::ListRepositories=>sqlx::query_scalar("SELECT jsonb_build_object('repository_url',repository_url,'platform',platform)
                 FROM repo WHERE is_public_repository AND ($2::text[] IS NULL OR repository_url = ANY($2))
                 AND ($1::timestamp IS NULL OR
                (last_update_datetime>$1-interval '72 hours' AND last_update_datetime<=$1)) ORDER BY repository_url COLLATE \"C\"")
                .bind(until.map(|at| at.naive_utc())).bind(keys).fetch_all(&self.pool).await?,
            _=>anyhow::bail!("InvalidRequest"),
        };
        Ok(rows
            .into_iter()
            .map(|j| j.0)
            .filter(|v| {
                command != Command::ListRepositories
                    || v["repository_url"]
                        .as_str()
                        .is_some_and(crate::entities::repositories::RepositoryAddress::is_valid)
            })
            .collect())
    }

    pub(crate) async fn federation_search(&self, command: Command, s: Search) -> Result<Value> {
        let mut tx = self.read_snapshot().await?;
        let (table, source): (&str, &str) = if command == Command::SearchUsers {
            ("users"," FROM users u WHERE u.status='Active'
             AND ($1::text IS NULL OR strpos(lower(u.login),lower($1))>0 OR u.hash_public_key ILIKE $4)
             AND ($2::uuid[] IS NULL OR u.uuid=ANY($2)) AND ($3::text IS NULL OR u.hash_public_key=$3)")
        } else {
            ("units"," FROM units u JOIN repo r ON u.repo_uuid=r.uuid WHERE
                ($1::text IS NULL OR strpos(lower(u.name),lower($1))>0) AND ($2::uuid[] IS NULL OR u.uuid=ANY($2))
                AND ($3::text IS NULL OR (r.is_public_repository AND r.repository_url=$3))
                AND ($4::uuid IS NULL OR u.creator_uuid=$4)
                AND ($5::uuid[] IS NULL OR EXISTS (SELECT 1 FROM units_io io WHERE io.unit_uuid=u.uuid AND io.uuid=ANY($5)))")
        };
        let fields = if command == Command::SearchUsers {
            "SELECT jsonb_strip_nulls(jsonb_build_object('uuid',u.uuid,'login',u.login,'hash_public_key',u.hash_public_key,
               'image_bin',replace(encode((SELECT image_bin FROM icons WHERE uuid=u.icon_uuid),'base64'),chr(10),'')))"
        } else {
            "SELECT jsonb_strip_nulls(jsonb_build_object('uuid',u.uuid,'name',u.name,'repo_name',CASE WHEN r.is_public_repository THEN
                regexp_replace(regexp_replace(r.repository_url,'^.*/',''),'[.]git$','') END,
                'is_offline',coalesce(u.last_state_datetime,u.create_datetime)<(now() AT TIME ZONE 'UTC')-interval '1 hour',
                'image_bin',replace(encode((SELECT image_bin FROM icons WHERE uuid=u.icon_uuid),'base64'),chr(10),'')))"
        };
        let order = if command == Command::SearchUsers {
            " ORDER BY u.uuid LIMIT $5 OFFSET $6"
        } else {
            " ORDER BY u.uuid LIMIT $6 OFFSET $7"
        };
        let mut count =
            sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!("SELECT count(*){source}")))
                .bind(&s.search_string)
                .bind(&s.uuids);
        let mut list =
            sqlx::query_scalar::<_, Json<Value>>(AssertSqlSafe(format!("{fields}{source}{order}")))
                .bind(&s.search_string)
                .bind(&s.uuids);
        if command == Command::SearchUsers {
            let pattern = s.search_string.as_deref().and_then(user_hash_pattern);
            count = count.bind(&s.hash_public_key).bind(pattern.clone());
            list = list.bind(&s.hash_public_key).bind(pattern);
        } else {
            count = count
                .bind(&s.repository_url)
                .bind(s.creator_uuid)
                .bind(&s.unit_io_uuids);
            list = list
                .bind(&s.repository_url)
                .bind(s.creator_uuid)
                .bind(&s.unit_io_uuids);
        }
        let total = count.fetch_one(&mut *tx).await?;
        let items = list
            .bind(s.limit)
            .bind(s.offset)
            .fetch_all(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(json!({"count":total, (table):items}))
    }
    pub(crate) async fn federation_ios(
        &self,
        id: Uuid,
    ) -> Result<(String, Vec<(Uuid, String, String)>)> {
        let mut tx = self.read_snapshot().await?;
        let hash=sqlx::query_scalar("SELECT hash_public_key FROM users JOIN units u ON users.uuid=u.creator_uuid WHERE u.uuid=$1")
            .bind(id).fetch_optional(&mut *tx).await?.context("UnitNotFound")?;
        let rows = sqlx::query_as(
            "SELECT uuid,topic_name,type FROM units_io WHERE unit_uuid=$1 ORDER BY uuid",
        )
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok((hash, rows))
    }
}

impl EndpointPeer {
    pub(crate) fn candidate(
        uuid: Uuid,
        hash: String,
        key: Vec<u8>,
        url: String,
        relay_instance_key_hashes: Vec<String>,
        supported_protocol_versions: Vec<String>,
    ) -> Self {
        Self {
            uuid,
            url,
            instance_key_hash: Some(hash),
            public_key: Some(key),
            relay_instance_key_hashes,
            supported_protocol_versions,
            trust_status: "Pending".into(),
            needs_schedule: true,
            publish_due: false,
            poll_due: false,
            fresh: false,
        }
    }
}
impl PostgresStore {
    pub(crate) async fn key_conflict(&self, url: &str, hash: &str) -> Result<()> {
        sqlx::query("INSERT INTO notifications(uuid,create_datetime,type,data,user_uuid,is_processed,is_read)
          SELECT gen_random_uuid(),now() AT TIME ZONE 'UTC','FederationKeyMismatch',
          jsonb_build_object('url',$1::text,'instance_key_hash',$2::text),u.uuid,false,false FROM users u
          WHERE role='Owner' AND status='Active'
          AND NOT EXISTS(SELECT FROM notifications WHERE type='FederationKeyMismatch' AND data->>'url'=$1
            AND create_datetime>now()-interval '1 hour')")
            .bind(url).bind(hash).execute(&self.pool).await?;
        Ok(())
    }
    pub(crate) async fn check_address(&self, url: &str, hash: &str) -> Result<()> {
        if let Some((status, expected)) = sqlx::query_as::<_, (String, Option<String>)>(
            "SELECT trust_status,instance_key_hash FROM peers WHERE url=$1",
        )
        .bind(url)
        .fetch_optional(&self.pool)
        .await?
        {
            ensure!(status != "Blocked", "PeerTrustRequired");
            if let Some(fp) = expected
                && fp != hash
            {
                self.key_conflict(url, &fp).await?;
                anyhow::bail!("PeerKeyMismatch");
            }
        }
        Ok(())
    }
}
