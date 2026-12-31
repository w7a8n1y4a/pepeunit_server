use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use klickhouse::{QueryBuilder, Row};

use super::{ChDateTime, ClickHouseStore};
use crate::entities::instances::monitoring::InstanceResourceSample;
use crate::use_cases::instances::monitoring::InstanceResourceHistory;
use crate::use_cases::instances::monitoring::collection::{DatabaseSize, WriteResourceHistory};
use crate::use_cases::instances::public_resources::{
    DeviceActivityPoint, InstanceLoadPoint, PublicResourceHistory,
};

#[derive(Row)]
struct ResourceRow {
    create_datetime: ChDateTime,
    cpu_percent: f64,
    ram_percent: f64,
    network_width_percent: f64,
    pu_instance_network_speed_limit: u64,
    pg_disk_percent: f64,
    cc_disk_percent: f64,
    network_rx_bytes_per_second: f64,
    network_tx_bytes_per_second: f64,
    pu_instance_network_monthly_traffic_limit: u64,
    pu_instance_network_traffic_reset_day: u8,
    pg_used_bytes: u64,
    cc_used_bytes: u64,
    pu_instance_pg_size_limit: u64,
    pu_instance_cc_size_limit: u64,
    is_calibration: u8,
}

#[derive(Row)]
struct TrafficTotal {
    sampled_minutes: u64,
    bytes: f64,
}

#[derive(Row)]
struct InstanceLoadRow {
    timestamp: ChDateTime,
    cpu_average: f64,
    ram_average: f64,
    network_average: f64,
    pg_average: f64,
    cc_average: f64,
}

#[derive(Row)]
struct DeviceActivityRow {
    timestamp: ChDateTime,
    requests: u64,
    bytes: u64,
    data_pipe_bytes: u64,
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
            network_rx_bytes_per_second: row.network_rx_bytes_per_second,
            network_tx_bytes_per_second: row.network_tx_bytes_per_second,
            pu_instance_network_monthly_traffic_limit: row
                .pu_instance_network_monthly_traffic_limit,
            pu_instance_network_traffic_reset_day: row.pu_instance_network_traffic_reset_day,
            pg_used_bytes: row.pg_used_bytes,
            cc_used_bytes: row.cc_used_bytes,
            pu_instance_pg_size_limit: row.pu_instance_pg_size_limit,
            pu_instance_cc_size_limit: row.pu_instance_cc_size_limit,
            is_calibration: row.is_calibration != 0,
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
            network_rx_bytes_per_second: sample.network_rx_bytes_per_second,
            network_tx_bytes_per_second: sample.network_tx_bytes_per_second,
            pu_instance_network_monthly_traffic_limit: sample
                .pu_instance_network_monthly_traffic_limit,
            pu_instance_network_traffic_reset_day: sample.pu_instance_network_traffic_reset_day,
            pg_used_bytes: sample.pg_used_bytes,
            cc_used_bytes: sample.cc_used_bytes,
            pu_instance_pg_size_limit: sample.pu_instance_pg_size_limit,
            pu_instance_cc_size_limit: sample.pu_instance_cc_size_limit,
            is_calibration: sample.is_calibration.into(),
        };
        self.insert(
            "INSERT INTO instance_resources_samples (create_datetime, cpu_percent, ram_percent,
                network_width_percent, pu_instance_network_speed_limit, pg_disk_percent, cc_disk_percent,
                    network_rx_bytes_per_second, network_tx_bytes_per_second,
                    pu_instance_network_monthly_traffic_limit, pu_instance_network_traffic_reset_day,
                    pg_used_bytes, cc_used_bytes,
                    pu_instance_pg_size_limit, pu_instance_cc_size_limit,
                    is_calibration) FORMAT Native",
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
                    network_width_percent, pu_instance_network_speed_limit, pg_disk_percent, cc_disk_percent,
                    network_rx_bytes_per_second, network_tx_bytes_per_second,
                    pu_instance_network_monthly_traffic_limit, pu_instance_network_traffic_reset_day,
                    pg_used_bytes, cc_used_bytes,
                    pu_instance_pg_size_limit, pu_instance_cc_size_limit,
                    is_calibration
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
                    sum(if(pu_instance_network_monthly_traffic_limit = 0,
                        network_width_percent * pu_instance_network_speed_limit / 100,
                        network_rx_bytes_per_second + network_tx_bytes_per_second) * {interval}) AS bytes
             FROM instance_resources_samples FINAL
             WHERE is_calibration = 0 AND create_datetime > toDateTime({start}, 'UTC') AND create_datetime <= toDateTime({end}, 'UTC')"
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

impl PublicResourceHistory for ClickHouseStore {
    async fn instance_load(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<InstanceLoadPoint>> {
        let rows: Vec<InstanceLoadRow> = self
            .connection
            .read(Self::RESOURCE_TIMEOUT, |client| async move {
                client
                    .query_collect(
                        QueryBuilder::new(
                            "SELECT toDateTime(toStartOfHour(create_datetime, 'UTC'), 'UTC') AS timestamp,
                                    avgIf(cpu_percent, isFinite(cpu_percent) AND cpu_percent >= 0) AS cpu_average,
                                    avgIf(ram_percent, isFinite(ram_percent) AND ram_percent >= 0) AS ram_average,
                                    avgIf(network_width_percent, isFinite(network_width_percent) AND network_width_percent >= 0) AS network_average,
                                    avgIf(pg_disk_percent, isFinite(pg_disk_percent) AND pg_disk_percent >= 0) AS pg_average,
                                    avgIf(cc_disk_percent, isFinite(cc_disk_percent) AND cc_disk_percent >= 0) AS cc_average
                             FROM instance_resources_samples FINAL
                             WHERE is_calibration = 0 AND create_datetime >= toDateTime($1, 'UTC')
                               AND create_datetime <= toDateTime($2, 'UTC')
                             GROUP BY timestamp ORDER BY timestamp",
                        )
                        .arg(start.timestamp())
                        .arg(end.timestamp()),
                    )
                    .await
            })
            .await
            .context("Read public instance load")?;
        let valid = |value: f64| (value.is_finite() && value >= 0.0).then_some(value);
        rows.into_iter()
            .map(|row| {
                Ok(InstanceLoadPoint {
                    timestamp: row.timestamp.try_into()?,
                    cpu_percent: valid(row.cpu_average),
                    ram_percent: valid(row.ram_average),
                    network_width_percent: valid(row.network_average),
                    pg_disk_percent: valid(row.pg_average),
                    cc_disk_percent: valid(row.cc_average),
                })
            })
            .collect()
    }

    async fn device_activity(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<DeviceActivityPoint>> {
        let rows: Vec<DeviceActivityRow> = self
            .connection
            .read(Self::RESOURCE_TIMEOUT, |client| async move {
                client
                    .query_collect(
                        QueryBuilder::new(
                            "SELECT start_window_datetime AS timestamp,
                                    sum(total_requests) AS requests, sum(total_bytes) AS bytes,
                                    sum(total_datapipe_bytes_increment) AS data_pipe_bytes
                             FROM unit_io_resources_aggregation
                             WHERE start_window_datetime >= toDateTime($1, 'UTC')
                               AND start_window_datetime <= toDateTime($2, 'UTC')
                             GROUP BY timestamp ORDER BY timestamp",
                        )
                        .arg(start.timestamp())
                        .arg(end.timestamp()),
                    )
                    .await
            })
            .await
            .context("Read aggregate instance UnitIO activity")?;
        rows.into_iter()
            .map(|row| {
                Ok(DeviceActivityPoint {
                    timestamp: row.timestamp.try_into()?,
                    requests: row.requests,
                    bytes: row.bytes,
                    data_pipe_bytes: row.data_pipe_bytes,
                })
            })
            .collect()
    }
}
