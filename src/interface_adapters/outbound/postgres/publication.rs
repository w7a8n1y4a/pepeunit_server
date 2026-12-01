use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use serde::Deserialize;
use serde::de::value::{Error as DecodeError, StrDeserializer};
use sqlx::types::Json;
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::instances::{
    FeatureFlags, OperationStatus, OperationType, PublicContacts, PublicMetrics, PublicRepository,
    PublishedOperation, RuntimePublicSettings,
};
use crate::entities::repositories::GitPlatform;
use crate::use_cases::instances::monitoring::InstanceMetricCounts;
use crate::use_cases::instances::{PublicationSettings, PublicationStore};

#[derive(sqlx::FromRow)]
struct PublicationRow {
    telegram_bot: String,
    feature_flags: Json<FeatureFlags>,
    settings: Json<RuntimePublicSettings>,
    email: String,
    telegram: String,
    icon_uuid: Uuid,
    latitude: Option<f64>,
    longitude: Option<f64>,
}

#[derive(sqlx::FromRow)]
struct OperationRow {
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
        let row: MetricsRow = sqlx::query_as(
            "SELECT (SELECT count(*) FROM users) AS user_count,
                    (SELECT count(*) FROM repo) AS repo_count,
                    (SELECT count(*) FROM units) AS unit_count,
                    (SELECT count(*) FROM units_io) AS unit_io_count,
                    (SELECT count(*) FROM links) AS link_count",
        )
        .fetch_one(&self.pool)
        .await
        .context("Read instance resource counts")?;
        Ok(row.into())
    }
}

impl PostgresStore {
    const PUBLIC_VISIBILITY: &str = "Public";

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

impl PublicationStore for PostgresStore {
    async fn instance_settings(&self) -> Result<PublicationSettings> {
        let row: PublicationRow = sqlx::query_as(
            "SELECT pu_telegram_bot_link AS telegram_bot, pu_instance_owner_email AS email,
                    pu_instance_owner_tg AS telegram, icon_uuid, pu_instance_lat AS latitude, pu_instance_lon AS longitude,
                    (SELECT to_jsonb(flags) FROM (SELECT
                        pu_ff_datapipe_enable, pu_ff_federation_enable, pu_ff_grafana_integration_enable,
                        pu_ff_notification_enable, pu_ff_prometheus_enable, pu_ff_telegram_bot_enable
                    ) AS flags) AS feature_flags,
                    (SELECT to_jsonb(settings) FROM (SELECT
                        pu_datapipe_default_last_value_enable, pu_datapipe_limit_unit_io_per_one_panel,
                        pu_instance_cipher_max_length, pu_instance_http_connect_timeout, pu_instance_http_timeout,
                        pu_instance_max_pagination_size, pu_instance_max_state_size, pu_instance_repo_max_size,
                        pu_instance_repo_min_interval_sync, pu_instance_retention_days, pu_instance_unit_log_expiration,
                        pu_instance_unit_state_send_interval, pu_instance_user_auth_token_expiration,
                        pu_instance_user_max_count, pu_instance_user_max_group, pu_mqtt_client_max_bytes_rate,
                        pu_mqtt_client_max_messages_rate, pu_mqtt_keepalive, pu_mqtt_max_client_connection_rate,
                        pu_mqtt_max_client_id_len, pu_mqtt_max_clients, pu_mqtt_max_len_message_queue,
                        pu_mqtt_max_payload_size, pu_mqtt_max_qos, pu_mqtt_max_topic_alias, pu_mqtt_max_topic_levels
                    ) AS settings) AS settings
             FROM instance_settings WHERE uuid = $1",
        ).bind(Self::SETTINGS_UUID).fetch_one(&self.pool).await.context("Read public instance settings")?;
        Ok(PublicationSettings {
            telegram_bot: row.telegram_bot,
            flags: row.feature_flags.0,
            settings: row.settings.0,
            contacts: PublicContacts {
                email: row.email,
                telegram: row.telegram,
            },
            icon_uuid: row.icon_uuid,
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
                    Ok(platform) => Some(PublicRepository { url, platform }),
                    Err(error) => {
                        tracing::warn!(%error, "Skip repository with an invalid Git platform");
                        None
                    }
                }
            })
            .collect())
    }

    async fn public_metrics(&self) -> Result<PublicMetrics> {
        let row: MetricsRow = sqlx::query_as(
            "SELECT
                (SELECT count(*) FROM users) AS user_count,
                (SELECT count(*) FROM repo WHERE is_public_repository IS TRUE) AS repo_count,
                (SELECT count(*) FROM units WHERE visibility_level = $1) AS unit_count,
                (SELECT count(*) FROM units_io WHERE visibility_level = $1) AS unit_io_count,
                (SELECT count(*) FROM links
                 JOIN units_io AS input ON input.uuid = links.input_uuid
                 JOIN units_io AS output ON output.uuid = links.output_uuid
                 WHERE input.visibility_level = $1 AND output.visibility_level = $1) AS link_count",
        )
        .bind(Self::PUBLIC_VISIBILITY)
        .fetch_one(&self.pool)
        .await
        .context("Read public instance metrics")?;
        Ok(row.into())
    }

    async fn latest_operation(&self, kind: OperationType) -> Result<Option<PublishedOperation>> {
        let statuses = [
            OperationStatus::Running,
            OperationStatus::Success,
            OperationStatus::Error,
        ]
        .map(OperationStatus::as_wire);
        let row: Option<OperationRow> = sqlx::query_as(
            "SELECT create_datetime, start_datetime, finish_datetime, status, result
             FROM operation_tasks WHERE task_type = $1 AND status = ANY($2::text[])
             ORDER BY start_datetime DESC NULLS LAST, create_datetime DESC LIMIT 1",
        )
        .bind(kind.as_wire())
        .bind(&statuses[..])
        .fetch_optional(&self.pool)
        .await
        .context("Read latest instance operation")?;
        row.map(|row| {
            Ok(PublishedOperation {
                created_at: row.create_datetime.and_utc(),
                started_at: row.start_datetime.map(|time| time.and_utc()),
                finished_at: row.finish_datetime.map(|time| time.and_utc()),
                status: OperationStatus::parse(&row.status)
                    .context("Unknown instance operation status")?,
                result: row.result,
            })
        })
        .transpose()
    }
}
