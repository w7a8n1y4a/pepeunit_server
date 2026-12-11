use anyhow::{Context, Result};
use sqlx::{Postgres, QueryBuilder, Transaction, types::Json};

use super::PostgresStore;
use crate::entities::instances::monitoring::TrafficLimits;
use crate::entities::instances::settings::{InstanceSettings, parse_network_interfaces};
use crate::interface_adapters::instance_settings::SettingField;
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
            "SELECT to_jsonb(settings) FROM instance_settings AS settings WHERE uuid = $1",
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
            "SELECT to_jsonb(settings) FROM instance_settings AS settings WHERE uuid = $1 FOR UPDATE",
        ).bind(Self::SETTINGS_UUID).fetch_optional(&mut *transaction).await.context("Lock instance settings")?;
        Ok(stored.map(|row| LockedPostgresSettings {
            transaction,
            settings: row.0,
        }))
    }
}

impl LockedInstanceSettings for LockedPostgresSettings {
    fn settings(&self) -> &InstanceSettings {
        &self.settings
    }

    async fn save(mut self, settings: InstanceSettings) -> Result<InstanceSettings> {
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
        self.transaction
            .commit()
            .await
            .context("Commit instance settings")?;
        Ok(settings)
    }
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
        let (postgres, clickhouse, network, interfaces, notifications): (i64, i64, i64, String, bool) = sqlx::query_as(
            "SELECT pu_instance_pg_size_limit, pu_instance_cc_size_limit, pu_instance_network_speed_limit,
                    pu_instance_network_interfaces, pu_ff_notification_enable FROM instance_settings WHERE uuid = $1",
        ).bind(Self::SETTINGS_UUID).fetch_one(&self.pool).await.context("Read resource settings")?;
        anyhow::ensure!(
            postgres > 0 && clickhouse > 0 && network > 0,
            "Resource limits must be positive"
        );
        Ok(ResourceQuotas {
            postgres_bytes: postgres as u64,
            clickhouse_bytes: clickhouse as u64,
            network_bytes_per_second: network as u64,
            network_interfaces: parse_network_interfaces(&interfaces)
                .map_err(anyhow::Error::msg)?
                .into_iter()
                .map(str::to_owned)
                .collect(),
            notifications,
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
