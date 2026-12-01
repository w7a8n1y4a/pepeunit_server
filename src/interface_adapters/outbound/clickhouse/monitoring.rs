use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use klickhouse::Row;

use super::{ChDateTime, ClickHouseStore};
use crate::entities::instances::monitoring::InstanceResourceSample;
use crate::use_cases::instances::monitoring::InstanceResourceHistory;
use crate::use_cases::instances::monitoring::collection::{DatabaseSize, WriteResourceHistory};

#[derive(Row)]
struct ResourceRow {
    create_datetime: ChDateTime,
    cpu_percent: f64,
    ram_percent: f64,
    network_width_percent: f64,
    pu_instance_network_speed_limit: u64,
    pg_disk_percent: f64,
    cc_disk_percent: f64,
}

#[derive(Row)]
struct TrafficTotal {
    sampled_minutes: u64,
    bytes: f64,
}

impl TryFrom<ResourceRow> for InstanceResourceSample {
    type Error = anyhow::Error;

    fn try_from(row: ResourceRow) -> Result<Self> {
        Ok(Self {
            create_datetime: row.create_datetime.try_into()?,
            cpu_percent: row.cpu_percent,
            ram_percent: row.ram_percent,
            network_width_percent: row.network_width_percent,
            pu_instance_network_speed_limit: row.pu_instance_network_speed_limit,
            pg_disk_percent: row.pg_disk_percent,
            cc_disk_percent: row.cc_disk_percent,
        })
    }
}

#[derive(Row)]
struct DatabaseUsage {
    bytes: u64,
}

impl DatabaseSize for ClickHouseStore {
    async fn database_size(&self) -> Result<u64> {
        let usage: DatabaseUsage = self.connection.request(Self::RESOURCE_TIMEOUT, |client| async move {
            client.query_one("SELECT sum(bytes_on_disk) AS bytes FROM system.parts WHERE active AND database = currentDatabase()").await
        }).await.context("Read ClickHouse disk usage")?;
        Ok(usage.bytes)
    }
}

impl WriteResourceHistory for ClickHouseStore {
    async fn append_resource_sample(&self, sample: InstanceResourceSample) -> Result<()> {
        let row = ResourceRow {
            create_datetime: sample
                .create_datetime
                .try_into()
                .context("Convert instance resource sample timestamp")?,
            cpu_percent: sample.cpu_percent,
            ram_percent: sample.ram_percent,
            network_width_percent: sample.network_width_percent,
            pu_instance_network_speed_limit: sample.pu_instance_network_speed_limit,
            pg_disk_percent: sample.pg_disk_percent,
            cc_disk_percent: sample.cc_disk_percent,
        };
        self.insert(
            "INSERT INTO instance_resources_samples (create_datetime, cpu_percent, ram_percent,
                network_width_percent, pu_instance_network_speed_limit, pg_disk_percent, cc_disk_percent) FORMAT Native",
            vec![row], Self::RESOURCE_TIMEOUT,
        ).await
    }
}

impl InstanceResourceHistory for ClickHouseStore {
    async fn samples(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<InstanceResourceSample>> {
        let ceil_seconds =
            |time: DateTime<Utc>| time.timestamp() + i64::from(time.timestamp_subsec_nanos() != 0);
        let start = ceil_seconds(start);
        let end = ceil_seconds(end);
        let sql = format!(
            "SELECT create_datetime, cpu_percent, ram_percent,
                    network_width_percent, pu_instance_network_speed_limit, pg_disk_percent, cc_disk_percent
             FROM instance_resources_samples FINAL
             WHERE create_datetime >= toDateTime({start}, 'UTC') AND create_datetime < toDateTime({end}, 'UTC')
             ORDER BY create_datetime"
        );
        let rows: Vec<ResourceRow> = self
            .connection
            .request(Self::RESOURCE_TIMEOUT, |connection| async move {
                connection.query_collect(sql).await
            })
            .await
            .context("Read instance resource samples")?;
        rows.into_iter()
            .map(InstanceResourceSample::try_from)
            .collect()
    }

    async fn network_traffic(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<(u64, f64)> {
        let start = start.timestamp();
        let end = end.timestamp();
        let interval = InstanceResourceSample::INTERVAL_SECONDS;
        let sql = format!(
            "SELECT count() AS sampled_minutes,
                    sum(network_width_percent * pu_instance_network_speed_limit * {interval} / 100) AS bytes
             FROM instance_resources_samples FINAL
             WHERE create_datetime > toDateTime({start}, 'UTC') AND create_datetime <= toDateTime({end}, 'UTC')"
        );
        let row: TrafficTotal = self
            .connection
            .request(Self::RESOURCE_TIMEOUT, |connection| async move {
                connection.query_one(sql).await
            })
            .await
            .context("Read instance network traffic")?;
        Ok((row.sampled_minutes, row.bytes))
    }
}
