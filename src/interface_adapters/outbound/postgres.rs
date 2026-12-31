macro_rules! published_firmware_asset {
    ($tag:literal, $asset_name:literal) => {
        concat!(
            "(",
            $tag,
            ".release_publish_datetime <= now()
                AND EXISTS (SELECT 1 FROM jsonb_array_elements(",
            $tag,
            ".assets) AS asset WHERE asset->>'name' = ",
            $asset_name,
            "))"
        )
    };
}

macro_rules! latest_release_tag_uuid {
    ($repo_uuid:literal, $branch:literal, $asset_name:literal) => {
        concat!(
            "(SELECT candidate.uuid FROM repository_tags AS candidate
              WHERE candidate.repo_uuid = ", $repo_uuid, "
                AND ", $branch, " = ANY(candidate.available_branches)
                AND ", published_firmware_asset!("candidate", $asset_name), "
              ORDER BY candidate.release_publish_datetime DESC NULLS LAST, candidate.tag_name COLLATE \"C\"
              LIMIT 1)"
        )
    };
}

macro_rules! selected_unit_tag_uuid {
    () => {
        concat!(
            "(CASE WHEN unit.is_auto_update_unit THEN ",
            latest_release_tag_uuid!(
                "unit.repo_uuid",
                "unit.target_branch",
                "unit.target_firmware_asset"
            ),
            " ELSE unit.target_repository_tag_uuid END)"
        )
    };
}

macro_rules! queue_firmware_failure {
    ($kind:literal) => {
        concat!(
            "INSERT INTO notifications (
                uuid, create_datetime, type, data, user_uuid, is_read, is_processed
             )
             SELECT gen_random_uuid(), at, ",
            $kind,
            ",
                    jsonb_build_object('unit', jsonb_build_object('uuid', uuid, 'name', name),
                                       'error', error),
                    creator_uuid, false, false
             FROM changed
             WHERE automatic AND error IS NOT NULL AND creator_uuid IS NOT NULL"
        )
    };
}

mod account_migration;
mod agents;
pub mod billing;
mod calibration;
mod device_visibility;
mod e2e_cleanup;
mod environments;
pub mod ethereum;
mod federation;
mod federation_links;
mod icons;
mod input_signals;
mod links;
mod listing;
pub(crate) mod metering;
mod notifications;
mod operations;
pub(crate) use federation::EndpointPeer;
mod peers;
mod publication;
mod repositories;
mod schema;
mod settings;
mod topics;
mod unit_list;
mod unit_management;
mod units;
mod users;

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDateTime, Timelike, Utc};
use sqlx::types::Json;
use sqlx::{
    Postgres, Transaction,
    pool::PoolConnection,
    postgres::{PgConnectOptions, PgPool, PgPoolOptions},
};
use uuid::Uuid;

use crate::entities::devices::payload::Rejection;
use crate::entities::devices::topics::Direction;
use crate::entities::notifications::ActivityNotice;
use crate::entities::telemetry::data_pipe::{Alert, AlertTarget};
use crate::use_cases::telemetry::buffers::LastValue;
use crate::use_cases::telemetry::configuration::{
    ConfigurationRepository, ConfigurationRows, ConfiguredPipe, Link, PipeConfiguration,
    TagSelection, UnitIo,
};
use crate::use_cases::telemetry::process_message::UnitState;

#[derive(Clone)]
pub struct PostgresStore {
    pool: PgPool,
    pub(crate) billing: Arc<crate::entities::billing::Access>,
    pub(crate) resources: crate::use_cases::telemetry::resources::ResourceMeter,
}

#[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct DataPipeSettingsRow {
    pub buffer_flush_interval: i32,
    pub buffer_max_size: i32,
    pub config_sync_interval: i32,
    pub mqtt_keep_alive: i32,
    pub cleanup_interval: i32,
    pub enabled: bool,
    pub unit_state_send_interval: i32,
}

pub(crate) use settings::LoggingSettingsRow;

#[derive(sqlx::FromRow)]
struct UnitTagRow {
    unit_uuid: Uuid,
    repo_uuid: Uuid,
    tag_uuid: Uuid,
    revision: String,
}

#[derive(sqlx::FromRow)]
struct UnitIoRow {
    uuid: Uuid,
    unit_uuid: Uuid,
    creator_uuid: Uuid,
    direction: String,
    topic_name: String,
}

#[derive(sqlx::FromRow)]
struct LinkRow {
    output_uuid: Uuid,
    input_uuid: Uuid,
    creator_uuid: Option<Uuid>,
}

#[derive(sqlx::FromRow)]
struct ActivePipeRow {
    uuid: Uuid,
    data_pipe_yml: Option<String>,
    unit_uuid: Uuid,
    creator_uuid: Uuid,
    topic_name: String,
    unit_name: String,
}

impl PostgresStore {
    const SETTINGS_UUID: Uuid = uuid::uuid!("00000000-0000-4000-8000-000000000001");
    const CLICKHOUSE_MIGRATION_LOCK: i64 = i64::from_be_bytes(*b"pepeutch");
    const RUNTIME_TIMEOUTS: [(&str, &str); 3] = [
        ("statement_timeout", "60s"),
        ("lock_timeout", "10s"),
        ("idle_in_transaction_session_timeout", "120s"),
    ];

    pub async fn connect(dsn: &str, maximum_connections: u32) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(maximum_connections)
            .connect(dsn)
            .await
            .context("Connect to PostgreSQL")?;
        Ok(Self {
            pool,
            billing: Default::default(),
            resources: Default::default(),
        })
    }

    pub async fn wait_until_ready(dsn: &str, maximum_connections: u32) -> Result<Self> {
        const CONNECTION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
        const RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);
        let options: PgConnectOptions =
            dsn.parse().context("Read PostgreSQL connection settings")?;
        loop {
            match PgPoolOptions::new()
                .max_connections(maximum_connections)
                .acquire_timeout(CONNECTION_TIMEOUT)
                .connect_with(options.clone())
                .await
            {
                Ok(pool) => {
                    return Ok(Self {
                        pool,
                        billing: Default::default(),
                        resources: Default::default(),
                    });
                }
                Err(sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut) => {}
                Err(sqlx::Error::Database(error))
                    if error
                        .code()
                        .is_some_and(|code| matches!(&*code, "3D000" | "57P03")) => {}
                Err(error) => return Err(error).context("Connect to PostgreSQL"),
            }
            eprintln!("Waiting for PostgreSQL and the configured database");
            tokio::time::sleep(RETRY_INTERVAL).await;
        }
    }

    pub(crate) async fn connect_runtime(dsn: &str, maximum_connections: u32) -> Result<Self> {
        let options: PgConnectOptions =
            dsn.parse().context("Read PostgreSQL connection settings")?;
        let options = options.options(Self::RUNTIME_TIMEOUTS);
        let pool = PgPoolOptions::new()
            .max_connections(maximum_connections)
            .acquire_timeout(std::time::Duration::from_secs(5))
            .connect_with(options)
            .await
            .context("Connect to PostgreSQL with runtime timeouts")?;
        Ok(Self {
            pool,
            billing: Default::default(),
            resources: Default::default(),
        })
    }

    pub(crate) async fn lock_clickhouse_migrations(&self) -> Result<PoolConnection<Postgres>> {
        self.migration_lock(Self::CLICKHOUSE_MIGRATION_LOCK)
            .await
            .context("Lock ClickHouse migrations")
    }

    async fn migration_lock(&self, key: i64) -> Result<PoolConnection<Postgres>> {
        let mut connection = self.pool.acquire().await?;
        connection.close_on_drop();
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(key)
            .execute(&mut *connection)
            .await?;
        Ok(connection)
    }

    async fn read_snapshot(&self) -> Result<Transaction<'static, Postgres>> {
        self.pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .context("Start read-only PostgreSQL snapshot")
    }

    pub async fn data_pipe_settings(&self) -> Result<DataPipeSettingsRow> {
        sqlx::query_as(
            "SELECT pu_datapipe_buffer_flush_interval AS buffer_flush_interval,
                    pu_datapipe_buffer_max_size AS buffer_max_size,
                    pu_datapipe_config_sync_interval AS config_sync_interval,
                    pu_datapipe_mqtt_keepalive AS mqtt_keep_alive,
                    pu_datapipe_nrecords_cleanup_interval AS cleanup_interval,
                    pu_ff_datapipe_enable AS enabled,
                    pu_instance_unit_state_send_interval AS unit_state_send_interval
               FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read DataPipe instance settings")
    }

    pub async fn set_last_message_error(
        &self,
        unit_io_uuid: Uuid,
        reason: &Rejection,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE units_io SET last_message_error = $2
             WHERE uuid = $1 AND last_message_error IS DISTINCT FROM $2",
        )
        .bind(unit_io_uuid)
        .bind(&reason.0)
        .execute(&self.pool)
        .await
        .context("Set last_message_error")?;
        Ok(())
    }

    pub async fn update_unit_state(&self, state: UnitState<'_>) -> Result<()> {
        let timeout = MessageTimeout::new(state.firmware_wait.num_seconds());
        sqlx::query(concat!(
            "WITH transition AS (
                SELECT unit.uuid, reported.uuid AS tag_uuid, CASE
                    WHEN unit.firmware_update_status IS DISTINCT FROM 'RequestSent' THEN NULL
                    WHEN reported.uuid = ", selected_unit_tag_uuid!(), "
                        AND $4 >= unit.last_firmware_update_datetime THEN 'Success'
                    WHEN unit.last_firmware_update_datetime < $5 THEN 'Error'
                END AS status
                FROM units AS unit
                LEFT JOIN repository_tags AS reported
                    ON reported.repo_uuid = unit.repo_uuid AND reported.tag_name = $3
                WHERE unit.uuid = $1 FOR UPDATE OF unit
             ), changed AS (
                UPDATE units AS unit SET
                    unit_state_dict = $2,
                    last_state_datetime = GREATEST(unit.last_state_datetime, $8),
                    current_repository_tag_uuid = transition.tag_uuid,
                    last_update_datetime = GREATEST(unit.last_update_datetime, $4),
                    firmware_update_status = COALESCE(transition.status, unit.firmware_update_status),
                    firmware_update_error = CASE transition.status
                        WHEN 'Success' THEN NULL
                        WHEN 'Error' THEN $6::text
                        ELSE unit.firmware_update_error
                    END,
                    last_firmware_update_datetime = CASE WHEN transition.status IS NULL
                        THEN unit.last_firmware_update_datetime END
                FROM transition WHERE unit.uuid = transition.uuid
                RETURNING unit.uuid, unit.name, unit.creator_uuid, $4::timestamp AS at,
                    unit.firmware_request_automatic AS automatic,
                    CASE WHEN transition.status = 'Error' THEN unit.firmware_update_error END AS error
             ) ",
            queue_firmware_failure!("$7"),
        ))
            .bind(state.unit_uuid)
            .bind(state.json)
            .bind(state.tag_name)
            .bind(state.at.naive_utc())
            .bind((state.at - state.firmware_wait).naive_utc())
            .bind(timeout.reason())
            .bind(ActivityNotice::FirmwareUpdateFailed.as_wire())
            .bind(state.received_at.naive_utc())
            .execute(&self.pool).await.context("Update reported Unit state")?;
        Ok(())
    }

    pub async fn touch_unit(&self, unit_uuid: Uuid, now: DateTime<Utc>) -> Result<()> {
        sqlx::query("UPDATE units SET last_update_datetime = GREATEST(last_update_datetime, $2) WHERE uuid = $1")
            .bind(unit_uuid).bind(now.naive_utc()).execute(&self.pool).await.context("Update Unit last activity")?;
        Ok(())
    }

    pub async fn store_last_values(&self, values: &HashMap<Uuid, LastValue>) -> Result<()> {
        let mut uuids = Vec::with_capacity(values.len());
        let mut states = Vec::with_capacity(values.len());
        let mut timestamps = Vec::with_capacity(values.len());
        for (uuid, value) in values {
            uuids.push(*uuid);
            states.push(value.value.as_str());
            let at = value.at.naive_utc();
            timestamps.push(at.with_nanosecond(0).unwrap_or(at));
        }
        sqlx::query(
            "UPDATE units_io AS t
                SET state = batch.state, last_update_datetime = batch.at
             FROM unnest($1::uuid[], $2::text[], $3::timestamp[]) AS batch(uuid, state, at)
             WHERE t.uuid = batch.uuid",
        )
        .bind(uuids)
        .bind(states)
        .bind(timestamps)
        .execute(&self.pool)
        .await
        .context("Update UnitIO last values")?;
        Ok(())
    }

    pub async fn store_alerts(&self, alerts: &[Alert]) -> Result<()> {
        if let Err(error) = self.insert_alerts(alerts).await {
            if !Self::invalid_alert(&error) {
                return Err(error).context("Insert DataPipe alerts");
            }
            for alert in alerts {
                match self.insert_alerts(std::slice::from_ref(alert)).await {
                    Err(error) if Self::invalid_alert(&error) => {
                        tracing::warn!(uuid = %alert.uuid, %error, "Skip invalid DataPipe alert");
                    }
                    Err(error) => return Err(error).context("Insert DataPipe alert"),
                    Ok(()) => {}
                }
            }
        }
        Ok(())
    }

    fn invalid_alert(error: &sqlx::Error) -> bool {
        error
            .as_database_error()
            .and_then(|error| error.code())
            .is_some_and(|code| code.starts_with("22") || code.starts_with("23"))
    }

    async fn insert_alerts(&self, alerts: &[Alert]) -> Result<(), sqlx::Error> {
        let uuids: Vec<_> = alerts.iter().map(|alert| alert.uuid).collect();
        let times: Vec<NaiveDateTime> = alerts.iter().map(|alert| alert.at.naive_utc()).collect();
        let users: Vec<_> = alerts.iter().map(|alert| alert.user_uuid).collect();
        let details: Vec<_> = alerts.iter().map(|alert| Json(&alert.details)).collect();
        sqlx::query(
            "INSERT INTO notifications (uuid, create_datetime, type, data, user_uuid, is_read, is_processed)
             SELECT uuid, at, $5, data, user_uuid, false, false
             FROM unnest($1::uuid[], $2::timestamp[], $3::jsonb[], $4::uuid[]) AS rows(uuid, at, data, user_uuid)
             ON CONFLICT (uuid) DO NOTHING",
        )
            .bind(uuids).bind(times).bind(details).bind(users).bind(ActivityNotice::DataPipeAlert.as_wire()).execute(&self.pool).await?;
        Ok(())
    }
}

impl ConfigurationRepository for PostgresStore {
    async fn rows(&self) -> Result<ConfigurationRows> {
        let mut transaction = self.read_snapshot().await?;
        let units: Vec<UnitTagRow> = sqlx::query_as(concat!(
            "SELECT unit.uuid AS unit_uuid, unit.repo_uuid, tag.uuid AS tag_uuid, tag.xmin::text AS revision
             FROM units AS unit
             JOIN repository_tags AS tag
                 ON tag.repo_uuid = unit.repo_uuid
                 AND tag.uuid = ", selected_unit_tag_uuid!()
        ))
        .fetch_all(&mut *transaction)
        .await
        .context("Read Unit versions")?;
        let nodes: Vec<UnitIoRow> = sqlx::query_as(
            "SELECT uuid, unit_uuid, creator_uuid, type AS direction, topic_name FROM units_io WHERE unit_uuid IS NOT NULL",
        ).fetch_all(&mut *transaction).await.context("Read UnitIOs")?;
        let links: Vec<LinkRow> = sqlx::query_as(
            "SELECT output_uuid, input_uuid, creator_uuid FROM links
             WHERE remote_instance_key_hash IS NULL AND (status IS NULL OR status='Active')",
        )
        .fetch_all(&mut *transaction)
        .await
        .context("Read links")?;
        let external: Vec<(Uuid,String,Uuid,Uuid)> = sqlx::query_as(
            "SELECT output_uuid, remote_instance_key_hash, proposal_uuid, remote_unit_io_uuid FROM links
             WHERE output_uuid IS NOT NULL AND remote_instance_key_hash IS NOT NULL AND status='Active' ORDER BY uuid"
        ).fetch_all(&mut *transaction).await.context("Read external links")?;
        transaction.commit().await?;
        let units = units
            .into_iter()
            .map(|unit| TagSelection {
                unit_uuid: unit.unit_uuid,
                tag: crate::use_cases::telemetry::configuration::TagManifestKey {
                    repo_uuid: unit.repo_uuid,
                    tag_uuid: unit.tag_uuid,
                    revision: unit.revision,
                },
            })
            .collect();
        let nodes = nodes
            .into_iter()
            .map(|row| {
                let direction = Direction::from_wire(&row.direction);
                ensure!(
                    direction.is_some(),
                    "Unknown UnitIO direction for {}",
                    row.uuid
                );
                Ok(UnitIo {
                    uuid: row.uuid,
                    unit_uuid: row.unit_uuid,
                    creator_uuid: row.creator_uuid,
                    direction: direction.context("Missing direction")?,
                    topic_name: row.topic_name,
                })
            })
            .collect::<Result<_>>()?;
        let links = links
            .into_iter()
            .map(|link| Link {
                output_uuid: link.output_uuid,
                input_uuid: link.input_uuid,
                creator_uuid: link.creator_uuid,
            })
            .collect();
        Ok(ConfigurationRows {
            units,
            nodes,
            links,
            external: external
                .into_iter()
                .map(|(output, peer, proposal, input)| {
                    (
                        output,
                        crate::use_cases::federation::delivery::Destination {
                            peer,
                            proposal,
                            input,
                        },
                    )
                })
                .collect(),
        })
    }

    async fn active_pipes(&self) -> Result<HashMap<Uuid, PipeConfiguration>> {
        let rows: Vec<ActivePipeRow> = sqlx::query_as(
            "SELECT io.uuid, io.data_pipe_yml, io.unit_uuid, io.creator_uuid, io.topic_name, unit.name AS unit_name
             FROM units_io AS io JOIN units AS unit ON unit.uuid = io.unit_uuid
             WHERE io.is_data_pipe_active IS TRUE",
        ).fetch_all(&self.pool).await.context("Read active DataPipe configurations")?;
        Ok(rows.into_iter().map(|row| {
            let pipe = match row.data_pipe_yml.as_deref().map(serde_json::from_str) {
                Some(Ok(config)) => PipeConfiguration::Parsed(Arc::new(ConfiguredPipe {
                    config,
                    target: AlertTarget {
                        unit_io_uuid: row.uuid,
                        unit_uuid: row.unit_uuid, creator_uuid: row.creator_uuid,
                        unit_name: row.unit_name, topic_name: row.topic_name,
                    },
                })),
                Some(Err(error)) => {
                    tracing::warn!(uuid = %row.uuid, %error, "Invalid stored DataPipe configuration");
                    PipeConfiguration::Invalid
                }
                None => PipeConfiguration::Missing,
            };
            (row.uuid, pipe)
        }).collect())
    }
}

struct MessageTimeout(i64);

impl MessageTimeout {
    const SECONDS_PER_MINUTE: i64 = 60;
    const MINUTES_PER_HOUR: i64 = 60;

    fn new(seconds: i64) -> Self {
        Self(seconds)
    }

    fn reason(&self) -> String {
        let minutes = self.0 / Self::SECONDS_PER_MINUTE;
        let seconds = self.0 % Self::SECONDS_PER_MINUTE;
        let hours = minutes / Self::MINUTES_PER_HOUR;
        let minutes = minutes % Self::MINUTES_PER_HOUR;
        let duration = if hours > 0 {
            format!("{hours}h{minutes}m{seconds}s")
        } else if minutes > 0 {
            format!("{minutes}m{seconds}s")
        } else {
            format!("{seconds}s")
        };
        format!("Firmware update was not confirmed within {duration}")
    }
}
mod dashboards;
