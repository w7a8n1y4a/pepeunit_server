use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result};
use sqlx::{Postgres, QueryBuilder, Transaction, types::Json};
use uuid::Uuid;

use super::{PostgresStore, unit_management::TopicPipeDefaults};
use crate::entities::devices::{firmware::BackendCommand, manifest::Manifest, topics::Direction};
use crate::entities::instances::monitoring::TrafficLimits;
use crate::entities::instances::settings::{InstanceSettings, parse_network_interfaces};
use crate::entities::telemetry::logs::LogOutput;
use crate::interface_adapters::instance_settings::SettingField;
use crate::interface_adapters::outbound::documents::unit_manifest::UnitManifestRepository;
use crate::use_cases::devices::unit_management::DefaultPipe;
use crate::use_cases::instances::manage::{InstanceSettingsWrites, LockedInstanceSettings};
use crate::use_cases::instances::monitoring::InstanceSettingsStore;
use crate::use_cases::instances::{HttpTimeouts, InstanceHttpRuntime};
use crate::use_cases::telemetry::samples::SampleUnits;

#[derive(PartialEq, Eq, sqlx::FromRow)]
pub(crate) struct LoggingSettingsRow {
    pub min_level: String,
    pub format: String,
}

impl PostgresStore {
    pub(crate) async fn logging_settings(&self) -> Result<LoggingSettingsRow> {
        sqlx::query_as(
            "SELECT pu_instance_log_min_level AS min_level, pu_instance_log_format AS format
             FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read instance logging settings")
    }
}

impl InstanceSettingsStore for PostgresStore {
    async fn settings(&self) -> Result<Option<InstanceSettings>> {
        let stored: Option<Json<InstanceSettings>> = sqlx::query_scalar(
            "SELECT to_jsonb(settings) || jsonb_build_object('pu_billing_resource_price',pu_billing_resource_price::text,'pu_billing_daily_bonus_credits',pu_billing_daily_bonus_credits::text) FROM instance_settings AS settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_optional(&self.pool)
        .await
        .context("Read owner instance settings")?;
        Ok(stored.map(|settings| settings.0))
    }

    async fn traffic_limits(&self) -> Result<TrafficLimits> {
        let (reset_day, monthly_bytes): (i32, i64) = sqlx::query_as(
            "SELECT pu_instance_network_traffic_reset_day, pu_instance_network_monthly_traffic_limit
             FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read monthly traffic limits")?;
        Ok(TrafficLimits {
            reset_day: reset_day.try_into().context("Invalid traffic reset day")?,
            monthly_bytes,
        })
    }
}

pub struct LockedPostgresSettings {
    store: PostgresStore,
    transaction: Transaction<'static, Postgres>,
    settings: InstanceSettings,
}

impl InstanceSettingsWrites for PostgresStore {
    type Locked = LockedPostgresSettings;

    async fn lock_settings(&self) -> Result<Option<Self::Locked>> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .context("Begin changing instance settings")?;
        let stored: Option<Json<InstanceSettings>> = sqlx::query_scalar(
            "SELECT to_jsonb(settings) || jsonb_build_object('pu_billing_resource_price',pu_billing_resource_price::text,'pu_billing_daily_bonus_credits',pu_billing_daily_bonus_credits::text) FROM instance_settings AS settings WHERE uuid = $1 FOR UPDATE",
        ).bind(Self::SETTINGS_UUID).fetch_optional(&mut *transaction).await.context("Lock instance settings")?;
        Ok(stored.map(|row| LockedPostgresSettings {
            transaction,
            settings: row.0,
            store: self.clone(),
        }))
    }
}

impl LockedInstanceSettings for LockedPostgresSettings {
    fn settings(&self) -> &InstanceSettings {
        &self.settings
    }

    async fn save(
        mut self,
        settings: InstanceSettings,
        fill_empty_pipes: bool,
    ) -> Result<InstanceSettings> {
        let columns = SettingField::ALL
            .iter()
            .map(|field| field.name)
            .collect::<Vec<_>>()
            .join(", ");
        {
            let mut query = QueryBuilder::new("UPDATE instance_settings SET (");
            query
                .push(&columns)
                .push(") = (SELECT ")
                .push(columns)
                .push(" FROM jsonb_populate_record(NULL::instance_settings, ")
                .push_bind(Json(&settings))
                .push(")) WHERE uuid = ")
                .push_bind(PostgresStore::SETTINGS_UUID);
            query
                .build()
                .execute(&mut *self.transaction)
                .await
                .context("Store instance settings")?;
        }
        PostgresStore::billing_settings_changed(&mut self.transaction, &self.settings, &settings)
            .await?;
        if fill_empty_pipes {
            fill_missing_pipes(&mut self.transaction).await?;
        }
        self.transaction
            .commit()
            .await
            .context("Commit instance settings")?;
        self.store.billing_changed().await;
        Ok(settings)
    }
}

#[derive(sqlx::FromRow)]
struct MissingPipe {
    uuid: Uuid,
    direction: String,
    topic_name: String,
    tag_uuid: Option<Uuid>,
}

impl MissingPipe {
    fn default_pipe(&self, manifest: Option<&Manifest>) -> Result<DefaultPipe> {
        let direction =
            Direction::from_wire(&self.direction).context("Invalid UnitIO direction")?;
        let reserved = match direction {
            Direction::Input => BackendCommand::ALL
                .into_iter()
                .any(|command| command.topic() == self.topic_name),
            Direction::Output => matches!(self.topic_name.as_str(), "state" | LogOutput::TOPIC),
        };
        let declaration = manifest
            .and_then(|manifest| manifest.topics(direction).get(&self.topic_name))
            .map(Arc::as_ref);
        Ok(DefaultPipe::for_topic(direction, reserved, declaration))
    }
}

async fn fill_missing_pipes(transaction: &mut Transaction<'_, Postgres>) -> Result<()> {
    const TAG_BATCH_SIZE: usize = 32;
    let rows: Vec<MissingPipe> = sqlx::query_as(concat!(
        "SELECT io.uuid, io.type AS direction, io.topic_name, ",
        selected_unit_tag_uuid!(),
        " AS tag_uuid
         FROM units_io AS io JOIN units AS unit ON unit.uuid = io.unit_uuid
         WHERE io.creator_uuid IS NOT NULL AND io.type IN ('Input', 'Output')
           AND NULLIF(btrim(io.data_pipe_yml, E' \t\r\n'), '') IS NULL
         ORDER BY tag_uuid, io.uuid",
    ))
    .fetch_all(&mut **transaction)
    .await
    .context("Read UnitIOs without configured DataPipes")?;
    if rows.is_empty() {
        return Ok(());
    }

    let manifests = Arc::new(UnitManifestRepository::new()?);
    let defaults = TopicPipeDefaults::encode()?;
    let mut uuids = Vec::with_capacity(rows.len());
    let mut configs = Vec::with_capacity(rows.len());
    let groups = rows
        .chunk_by(|a, b| a.tag_uuid == b.tag_uuid)
        .collect::<Vec<_>>();
    for batch in groups.chunks(TAG_BATCH_SIZE) {
        let tags: Vec<_> = batch.iter().filter_map(|group| group[0].tag_uuid).collect();
        let mut files = HashMap::<Uuid, Vec<u8>>::new();
        if !tags.is_empty() {
            let selected = sqlx::query_as::<_, (Uuid, Vec<u8>)>(
                "SELECT uuid, unit_yml_file FROM repository_tags WHERE uuid = ANY($1)",
            )
            .bind(tags)
            .fetch_all(&mut **transaction)
            .await
            .context("Read selected Unit manifests for default DataPipes")?;
            files.extend(selected);
        }
        for &group in batch {
            let manifest = if let Some(uuid) = group[0].tag_uuid
                && let Some(bytes) = files.remove(&uuid)
            {
                let reader = manifests.clone();
                tokio::task::spawn_blocking(move || match reader.read_tagged(&bytes) {
                    Ok(manifest) => Some(manifest),
                    Err(error) => {
                        tracing::warn!(%uuid, %error, "Cannot infer default DataPipe types");
                        None
                    }
                })
                .await
                .context("Join the Unit manifest reader")?
            } else {
                None
            };
            for row in group {
                uuids.push(row.uuid);
                configs.push(defaults.get(row.default_pipe(manifest.as_ref())?)?);
            }
        }
    }
    sqlx::query(
        "UPDATE units_io AS io
         SET is_data_pipe_active = true, data_pipe_yml = defaults.config
         FROM unnest($1::uuid[], $2::text[]) AS defaults(uuid, config)
         WHERE io.uuid = defaults.uuid AND NULLIF(btrim(io.data_pipe_yml, E' \t\r\n'), '') IS NULL",
    )
    .bind(uuids)
    .bind(configs)
    .execute(&mut **transaction)
    .await
    .context("Configure default DataPipes for existing UnitIOs")?;
    Ok(())
}

impl SampleUnits for PostgresStore {
    async fn data_pipe_enabled(&self) -> Result<bool> {
        sqlx::query_scalar("SELECT pu_ff_datapipe_enable FROM instance_settings WHERE uuid = $1")
            .bind(Self::SETTINGS_UUID)
            .fetch_one(&self.pool)
            .await
            .context("Read DataPipe feature flag")
    }
}

impl InstanceHttpRuntime for PostgresStore {
    async fn http_timeouts(&self) -> Result<HttpTimeouts> {
        use std::time::Duration;

        let (connect, request) = sqlx::query_as(
            "SELECT pu_instance_http_connect_timeout, pu_instance_http_timeout FROM instance_settings WHERE uuid = $1",
        ).bind(Self::SETTINGS_UUID).fetch_one(&self.pool).await.context("Read HTTP connection timeouts")?;
        Ok(HttpTimeouts {
            connect: Duration::try_from_secs_f64(connect)
                .context("Invalid HTTP connect timeout")?,
            request: Duration::try_from_secs_f64(request)
                .context("Invalid HTTP request timeout")?,
        })
    }
}
use crate::use_cases::instances::monitoring::collection::{
    DatabaseSize, ResourceQuotas, ResourceQuotasStore,
};

impl ResourceQuotasStore for PostgresStore {
    async fn resource_quotas(&self) -> anyhow::Result<ResourceQuotas> {
        let (postgres, clickhouse, network, interfaces, monthly_traffic, reset_day): (i64, i64, i64, String, i64, i32) = sqlx::query_as(
            "SELECT pu_instance_pg_size_limit, pu_instance_cc_size_limit, pu_instance_network_speed_limit,
                    pu_instance_network_interfaces, pu_instance_network_monthly_traffic_limit,
                    pu_instance_network_traffic_reset_day FROM instance_settings WHERE uuid = $1",
        ).bind(Self::SETTINGS_UUID).fetch_one(&self.pool).await.context("Read resource settings")?;
        anyhow::ensure!(
            postgres > 0
                && clickhouse > 0
                && network > 0
                && monthly_traffic > 0
                && (1..=31).contains(&reset_day),
            "Resource limits must be positive"
        );
        Ok(ResourceQuotas {
            postgres_bytes: postgres as u64,
            clickhouse_bytes: clickhouse as u64,
            network_bytes_per_second: network as u64,
            monthly_traffic_bytes: monthly_traffic as u64,
            traffic_reset_day: reset_day as u8,
            is_calibration: self.is_calibration() || self.resources.recently_calibrated(),
            network_interfaces: parse_network_interfaces(&interfaces)
                .map_err(anyhow::Error::msg)?
                .into_iter()
                .map(str::to_owned)
                .collect(),
        })
    }
}

impl DatabaseSize for PostgresStore {
    async fn database_size(&self) -> anyhow::Result<u64> {
        let bytes: i64 = sqlx::query_scalar("SELECT pg_database_size(current_database())")
            .fetch_one(&self.pool)
            .await
            .context("Read PostgreSQL database size")?;
        bytes.try_into().context("Invalid PostgreSQL database size")
    }
}
