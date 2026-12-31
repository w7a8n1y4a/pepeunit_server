use std::collections::BTreeMap;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde::Deserialize;
use serde::de::value::{Error as DecodeError, StrDeserializer};
use sqlx::types::Json;
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::federation::{CollectionStatus, PeerTrust};
use crate::entities::instances::{
    FeatureFlags, OperationStatus, OperationType, PublicContacts, PublicMetrics, PublicRepository,
    PublishedOperation, RuntimePublicSettings,
};
use crate::entities::repositories::{GitPlatform, RepositoryAddress};
use crate::use_cases::instances::monitoring::InstanceMetricCounts;
use crate::use_cases::instances::public_dashboard::{
    ActivePeerMetrics, DashboardFederationStore, DashboardVersionHistory, DeviceHour, VersionDay,
};
use crate::use_cases::instances::{PublicationSettings, PublicationStore, PublishedOperations};

#[derive(sqlx::FromRow)]
struct PublicationRow {
    is_billing_initialized: bool,
    billing_message_price_wei: Option<String>,
    billing_storage_price_wei: Option<String>,
    billing_daily_bonus_wei: Option<String>,
    telegram_bot: String,
    feature_flags: Json<FeatureFlags>,
    settings: Json<RuntimePublicSettings>,
    email: String,
    telegram: String,
    icon_uuid: Uuid,
    image_bin: Vec<u8>,
    latitude: Option<f64>,
    longitude: Option<f64>,
}

#[derive(sqlx::FromRow)]
struct OperationRow {
    task_type: String,
    create_datetime: NaiveDateTime,
    start_datetime: Option<NaiveDateTime>,
    finish_datetime: Option<NaiveDateTime>,
    status: String,
    result: Option<String>,
}

#[derive(sqlx::FromRow)]
struct MetricsRow {
    user_count: i64,
    repo_count: i64,
    unit_count: i64,
    unit_io_count: i64,
    link_count: i64,
}

impl From<MetricsRow> for PublicMetrics {
    fn from(row: MetricsRow) -> Self {
        Self {
            user_count: row.user_count,
            repo_count: row.repo_count,
            unit_count: row.unit_count,
            unit_io_count: row.unit_io_count,
            link_count: row.link_count,
        }
    }
}

impl InstanceMetricCounts for PostgresStore {
    async fn total_metrics(&self) -> Result<PublicMetrics> {
        self.instance_metrics(false).await
    }
}

impl PostgresStore {
    async fn instance_metrics(&self, public_only: bool) -> Result<PublicMetrics> {
        let row: MetricsRow = sqlx::query_as(
            "SELECT (SELECT count(*) FROM users) AS user_count,
                    (SELECT count(*) FROM repo WHERE NOT $1 OR is_public_repository IS TRUE) AS repo_count,
                    (SELECT count(*) FROM units) AS unit_count,
                    (SELECT count(*) FROM units_io) AS unit_io_count,
                    (SELECT count(*) FROM links WHERE status IS DISTINCT FROM 'Deleted'
                     AND (NOT $1 OR status IS NULL OR status = 'Active')) AS link_count",
        )
        .bind(public_only)
        .fetch_one(&self.pool)
        .await
        .context("Read instance resource counts")?;
        Ok(row.into())
    }

    pub async fn public_pagination_limit(&self) -> Result<i32> {
        sqlx::query_scalar(
            "SELECT pu_instance_max_pagination_size FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read the instance pagination limit")
    }
}

impl DashboardVersionHistory for PostgresStore {
    async fn version_days(&self, first: NaiveDate, last: NaiveDate) -> Result<Vec<VersionDay>> {
        let rows: Vec<(NaiveDate, Json<BTreeMap<String, i64>>)> = sqlx::query_as(
            "SELECT day, counts FROM federation_version_days
             WHERE day BETWEEN $1 AND $2 ORDER BY day",
        )
        .bind(first)
        .bind(last)
        .fetch_all(&self.pool)
        .await
        .context("Read federation version history")?;
        Ok(rows
            .into_iter()
            .map(|(date, Json(counts))| VersionDay { date, counts })
            .collect())
    }

    async fn record_version_day(
        &self,
        at: DateTime<Utc>,
        counts: &BTreeMap<String, i64>,
        first: NaiveDate,
    ) -> Result<()> {
        let day = at.date_naive();
        ensure!(first <= day, "Version history starts after the observation");
        sqlx::query(
            "WITH saved AS (
                INSERT INTO federation_version_days AS history (day, observed_at, counts)
                SELECT $1::date, $2::timestamptz, $3::jsonb
                WHERE $1 = (clock_timestamp() AT TIME ZONE 'UTC')::date
                ON CONFLICT (day) DO UPDATE SET
                    observed_at = EXCLUDED.observed_at,
                    counts = EXCLUDED.counts
                WHERE history.observed_at < EXCLUDED.observed_at
                    AND history.day = (clock_timestamp() AT TIME ZONE 'UTC')::date
                RETURNING day
             )
             DELETE FROM federation_version_days
             WHERE day < $4 AND EXISTS (SELECT 1 FROM saved)",
        )
        .bind(day)
        .bind(at)
        .bind(Json(counts))
        .bind(first)
        .execute(&self.pool)
        .await
        .context("Record federation version history")?;
        Ok(())
    }
}

impl DashboardFederationStore for PostgresStore {
    async fn active_peer_metrics(
        &self,
        since: DateTime<Utc>,
        through: DateTime<Utc>,
        exclude_url: Option<&str>,
    ) -> Result<ActivePeerMetrics> {
        let (instances, devices, users, links) = sqlx::query_as(
            "WITH active AS (
                SELECT COALESCE(state->'metrics', (state->'state') || jsonb_build_object('link_count',
                    COALESCE((state#>>'{state,external_link_count}')::numeric,0)+COALESCE((state#>>'{state,internal_link_count}')::numeric,0))) AS metrics FROM peers
                WHERE trust_status = $1 AND last_success_datetime BETWEEN $2 AND $3
                    AND ($5::text IS NULL OR url <> $5)
             ), peer_counts AS (
                SELECT field, CASE WHEN jsonb_typeof(raw_count) = 'number'
                                   THEN raw_count::numeric END AS value
                FROM active
                CROSS JOIN LATERAL (VALUES
                    ('unit_count', metrics->'unit_count'),
                    ('user_count', metrics->'user_count'),
                    ('link_count', metrics->'link_count')
                ) AS counts(field, raw_count)
             ), totals AS (
                SELECT field, LEAST(SUM(value), $4::bigint)::bigint AS total
                FROM peer_counts
                WHERE value BETWEEN 0 AND $4 AND value = trunc(value)
                GROUP BY field
             )
             SELECT (SELECT count(*) FROM active),
                    COALESCE(max(total) FILTER (WHERE field = 'unit_count'), 0),
                    COALESCE(max(total) FILTER (WHERE field = 'user_count'), 0),
                    COALESCE(max(total) FILTER (WHERE field = 'link_count'), 0)
             FROM totals",
        )
        .bind(PeerTrust::Trust.as_wire())
        .bind(since.naive_utc())
        .bind(through.naive_utc())
        .bind(i64::MAX)
        .bind(exclude_url)
        .fetch_one(&self.pool)
        .await
        .context("Read active federation metrics")?;
        Ok(ActivePeerMetrics {
            instances,
            devices,
            users,
            links,
        })
    }

    async fn device_history(
        &self,
        first: DateTime<Utc>,
        last: DateTime<Utc>,
    ) -> Result<Vec<DeviceHour>> {
        let rows: Vec<(DateTime<Utc>, i64)> = sqlx::query_as(
            "SELECT sample_at, device_count FROM federation_device_hours
             WHERE sample_at BETWEEN $1 AND $2 ORDER BY sample_at",
        )
        .bind(first)
        .bind(last)
        .fetch_all(&self.pool)
        .await
        .context("Read federation device history")?;
        Ok(rows
            .into_iter()
            .map(|(timestamp, count)| DeviceHour { timestamp, count })
            .collect())
    }

    async fn record_device_hour(
        &self,
        hour: DateTime<Utc>,
        count: i64,
        first: DateTime<Utc>,
    ) -> Result<()> {
        ensure!(first <= hour, "Device history starts after the observation");
        sqlx::query(
            "WITH saved AS (
                INSERT INTO federation_device_hours (sample_at, device_count)
                VALUES ($1, $2) ON CONFLICT (sample_at) DO NOTHING
             )
             DELETE FROM federation_device_hours WHERE sample_at < $3",
        )
        .bind(hour)
        .bind(count)
        .bind(first)
        .execute(&self.pool)
        .await
        .context("Record federation device history")?;
        Ok(())
    }
}

impl PublicationStore for PostgresStore {
    async fn instance_settings(&self) -> Result<PublicationSettings> {
        let row: PublicationRow = sqlx::query_as(
            "WITH latest AS (
                 SELECT resource_price_wei*100*(SELECT avg(k) FROM unnest(minute_multipliers) k) AS numerator,
                        calibrated_ops_per_second,storage_capacity_bytes
                 FROM billing_rate_hours WHERE closed_at IS NOT NULL AND hour_utc<date_trunc('hour',now(),'UTC')
                 ORDER BY hour_utc DESC LIMIT 1
             )
             SELECT pu_ff_billing_enable OR EXISTS (SELECT FROM billing_schedule WHERE last_bonus_day IS NOT NULL) AS is_billing_initialized,
                    CASE WHEN pu_ff_billing_enable THEN (SELECT trim_scale(numerator/(24::numeric*calibrated_ops_per_second))::text FROM latest) END AS billing_message_price_wei,
                    CASE WHEN pu_ff_billing_enable THEN (SELECT trim_scale(numerator*1000000000/(24::numeric*storage_capacity_bytes))::text FROM latest) END AS billing_storage_price_wei,
                    CASE WHEN pu_ff_billing_enable THEN pu_billing_daily_bonus_credits::text END AS billing_daily_bonus_wei,
                    pu_telegram_bot_link AS telegram_bot, pu_instance_owner_email AS email,
                    pu_instance_owner_tg AS telegram, icon_uuid, icons.image_bin, pu_instance_lat AS latitude, pu_instance_lon AS longitude,
                    (SELECT to_jsonb(flags) FROM (SELECT
                        pu_ff_datapipe_enable, pu_ff_federation_enable, pu_ff_telegram_bot_enable,pu_ff_billing_enable,pu_ff_registration_enable
                    ) AS flags) AS feature_flags,
                    (SELECT to_jsonb(settings) FROM (SELECT
                        pu_datapipe_default_last_value_enable, pu_datapipe_limit_unit_io_per_one_panel,
                        pu_instance_cipher_max_length, pu_instance_http_connect_timeout, pu_instance_http_timeout,
                        pu_instance_max_pagination_size, pu_instance_max_state_size,
                        pu_instance_repo_min_interval_sync, pu_instance_retention_days,
                        pu_instance_unit_state_send_interval, pu_instance_user_auth_token_expiration,
                        pu_instance_user_max_count, pu_mqtt_client_max_bytes_rate, pu_mqtt_client_max_messages_rate,
                        pu_mqtt_keepalive, pu_mqtt_max_client_connection_rate,
                        pu_mqtt_max_client_id_len, pu_mqtt_max_clients, pu_mqtt_max_len_message_queue,
                        pu_mqtt_max_payload_size, pu_mqtt_max_qos, pu_mqtt_max_topic_alias, pu_mqtt_max_topic_levels
                    ) AS settings) AS settings
             FROM instance_settings JOIN icons ON icons.uuid = instance_settings.icon_uuid
             WHERE instance_settings.uuid = $1",
        ).bind(Self::SETTINGS_UUID).fetch_one(&self.pool).await.context("Read public instance settings")?;
        Ok(PublicationSettings {
            is_billing_initialized: row.is_billing_initialized,
            billing_message_price_wei: row.billing_message_price_wei,
            billing_storage_price_wei: row.billing_storage_price_wei,
            billing_daily_bonus_wei: row.billing_daily_bonus_wei,
            telegram_bot: row.telegram_bot,
            flags: row.feature_flags.0,
            settings: row.settings.0,
            contacts: PublicContacts {
                email: row.email,
                telegram: row.telegram,
            },
            icon_uuid: row.icon_uuid,
            image: row.image_bin,
            latitude: row.latitude,
            longitude: row.longitude,
        })
    }

    async fn public_repositories(&self) -> Result<Vec<PublicRepository>> {
        let repos: Vec<(String, String)> = sqlx::query_as(
            "SELECT repository_url, platform FROM repo
             WHERE is_public_repository IS TRUE ORDER BY repository_url ASC",
        )
        .fetch_all(&self.pool)
        .await
        .context("Read published repositories")?;
        Ok(repos
            .into_iter()
            .filter_map(|(url, platform)| {
                match GitPlatform::deserialize(StrDeserializer::<DecodeError>::new(&platform)) {
                    Ok(platform) => RepositoryAddress::published(url)
                        .map(|url| PublicRepository { url, platform }),
                    Err(error) => {
                        tracing::warn!(%error, "Skip repository with an invalid Git platform");
                        None
                    }
                }
            })
            .collect())
    }

    async fn public_metrics(&self) -> Result<PublicMetrics> {
        self.instance_metrics(true).await
    }

    async fn active_peer_version_counts(
        &self,
        local_address: &str,
    ) -> Result<BTreeMap<String, i64>> {
        let counts: Vec<(String, i64)> = sqlx::query_as(
            "SELECT COALESCE(state#>>'{instance,version}',state->>'version') AS version, count(*)
             FROM peers
             WHERE trust_status = $1 AND last_collection_status = $2 AND url <> $3
                 AND COALESCE(state#>>'{instance,version}',state->>'version','') <> ''
             GROUP BY version",
        )
        .bind(PeerTrust::Trust.as_wire())
        .bind(CollectionStatus::Success.as_wire())
        .bind(local_address)
        .fetch_all(&self.pool)
        .await
        .context("Read active federation versions")?;
        Ok(counts.into_iter().collect())
    }

    async fn latest_operations(&self) -> Result<PublishedOperations> {
        let statuses = [
            OperationStatus::Running,
            OperationStatus::Success,
            OperationStatus::Error,
        ]
        .map(OperationStatus::as_wire);
        let rows: Vec<OperationRow> = sqlx::query_as(
            "SELECT DISTINCT ON (task_type) task_type, create_datetime, start_datetime,
                    finish_datetime, status, result
             FROM operation_tasks WHERE task_type IN ($1, $2) AND status = ANY($3::text[])
             ORDER BY task_type, start_datetime DESC NULLS LAST, create_datetime DESC",
        )
        .bind(OperationType::ApiE2e.as_wire())
        .bind(OperationType::Reboot.as_wire())
        .bind(&statuses[..])
        .fetch_all(&self.pool)
        .await
        .context("Read latest instance operations")?;
        let mut operations = PublishedOperations::default();
        for row in rows {
            let operation = PublishedOperation {
                created_at: row.create_datetime.and_utc(),
                started_at: row.start_datetime.map(|time| time.and_utc()),
                finished_at: row.finish_datetime.map(|time| time.and_utc()),
                status: OperationStatus::parse(&row.status)
                    .context("Unknown instance operation status")?,
                result: row.result,
            };
            if row.task_type == OperationType::ApiE2e.as_wire() {
                operations.tests = Some(operation);
            } else {
                operations.reboot = Some(operation);
            }
        }
        Ok(operations)
    }
}
