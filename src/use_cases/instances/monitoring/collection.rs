use std::future::Future;

use anyhow::{Context, Result};
use chrono::{DateTime, Timelike, Utc};

use crate::entities::instances::monitoring::{InstanceResourceSample, ResourceMetric};
use crate::use_cases::{
    errors::ApplicationError,
    identity::OwnerAccount,
    notifications::{
        NotificationInbox,
        reports::{ActivityReports, NotifyResourceLimits},
    },
};

pub struct HostResources {
    pub cpu_percent: f64,
    pub ram_percent: f64,
    pub network_rx_bytes_per_second: f64,
    pub network_tx_bytes_per_second: f64,
}

pub struct ResourceQuotas {
    pub postgres_bytes: u64,
    pub clickhouse_bytes: u64,
    pub network_bytes_per_second: u64,
    pub network_interfaces: Vec<String>,
    pub monthly_traffic_bytes: u64,
    pub traffic_reset_day: u8,
    pub is_calibration: bool,
}

pub trait ResourceQuotasStore: Send + Sync {
    fn resource_quotas(&self) -> impl Future<Output = Result<ResourceQuotas>> + Send;
}

pub trait ResourceMeasurements: Send + Sync {
    fn measure(
        &mut self,
        moment: DateTime<Utc>,
        network_interfaces: &[String],
    ) -> impl Future<Output = Result<Option<HostResources>>> + Send;
}

pub trait DatabaseSize: Send + Sync {
    fn database_size(&self) -> impl Future<Output = Result<u64>> + Send;
}

pub trait WriteResourceHistory: DatabaseSize {
    fn append_resource_sample(
        &self,
        sample: InstanceResourceSample,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub struct CollectInstanceResources<R, H, M> {
    pub store: R,
    pub history: H,
    pub monitor: M,
    pub alerts: NotifyResourceLimits<R>,
}

impl<R, H, M> CollectInstanceResources<R, H, M>
where
    R: ResourceQuotasStore + DatabaseSize + ActivityReports + NotificationInbox + OwnerAccount,
    H: WriteResourceHistory,
    M: ResourceMeasurements,
{
    const PERCENT: f64 = 100.0;

    pub async fn execute(&mut self, now: DateTime<Utc>) -> Result<(), ApplicationError> {
        let at = now
            .with_second(0)
            .and_then(|time| time.with_nanosecond(0))
            .context("Resource sample time")?;
        let limits = self.store.resource_quotas().await?;
        let Some(usage) = self.monitor.measure(at, &limits.network_interfaces).await? else {
            return Ok(());
        };
        let (postgres_bytes, clickhouse_bytes) =
            tokio::try_join!(self.store.database_size(), self.history.database_size())?;
        let sample = InstanceResourceSample {
            create_datetime: at,
            cpu_percent: usage.cpu_percent,
            ram_percent: usage.ram_percent,
            network_width_percent: Self::PERCENT
                * (usage.network_rx_bytes_per_second + usage.network_tx_bytes_per_second)
                / limits.network_bytes_per_second as f64,
            pu_instance_network_speed_limit: limits.network_bytes_per_second,
            network_rx_bytes_per_second: usage.network_rx_bytes_per_second,
            network_tx_bytes_per_second: usage.network_tx_bytes_per_second,
            pu_instance_network_monthly_traffic_limit: limits.monthly_traffic_bytes,
            pu_instance_network_traffic_reset_day: limits.traffic_reset_day,
            pg_used_bytes: postgres_bytes,
            cc_used_bytes: clickhouse_bytes,
            pu_instance_pg_size_limit: limits.postgres_bytes,
            pu_instance_cc_size_limit: limits.clickhouse_bytes,
            is_calibration: limits.is_calibration,
            pg_disk_percent: Self::PERCENT * postgres_bytes as f64 / limits.postgres_bytes as f64,
            cc_disk_percent: Self::PERCENT * clickhouse_bytes as f64
                / limits.clickhouse_bytes as f64,
        };
        let metrics = [
            (ResourceMetric::Cpu, sample.cpu_percent),
            (ResourceMetric::Ram, sample.ram_percent),
            (ResourceMetric::Network, sample.network_width_percent),
            (ResourceMetric::Postgres, sample.pg_disk_percent),
            (ResourceMetric::ClickHouse, sample.cc_disk_percent),
        ];
        self.history.append_resource_sample(sample).await?;
        if limits.is_calibration {
            return Ok(());
        }
        self.alerts
            .execute(
                at,
                metrics,
                [
                    (ResourceMetric::Network, limits.network_bytes_per_second),
                    (ResourceMetric::Postgres, limits.postgres_bytes),
                    (ResourceMetric::ClickHouse, limits.clickhouse_bytes),
                ],
            )
            .await
    }
}
