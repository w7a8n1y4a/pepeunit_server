use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use klickhouse::Row;

use super::{ChDateTime, ClickHouseStore};
use crate::use_cases::instances::public_dashboard::{
    DeviceActivityPoint, InstanceLoadPoint, PublicDashboardHistory,
};

#[derive(Row)]
struct InstanceLoadRow {
    timestamp: ChDateTime,
    cpu_average: f64,
    ram_average: f64,
    network_average: f64,
}

#[derive(Row)]
struct DeviceActivityRow {
    timestamp: ChDateTime,
    requests: u64,
    bytes: u64,
}

impl PublicDashboardHistory for ClickHouseStore {
    async fn instance_load(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<InstanceLoadPoint>> {
        let start = start.timestamp();
        let end = end.timestamp();
        let sql = format!(
            "SELECT toDateTime(toStartOfHour(create_datetime), 'UTC') AS timestamp,
                    avg(cpu_percent) AS cpu_average, avg(ram_percent) AS ram_average,
                    avg(network_width_percent) AS network_average
             FROM instance_resources_samples FINAL
             WHERE create_datetime >= toDateTime({start}, 'UTC')
               AND create_datetime <= toDateTime({end}, 'UTC')
             GROUP BY timestamp ORDER BY timestamp"
        );
        let rows: Vec<InstanceLoadRow> = self
            .connection
            .request(Self::RESOURCE_TIMEOUT, |connection| async move {
                connection.query_collect(sql).await
            })
            .await
            .context("Read public instance load")?;
        rows.into_iter()
            .map(|row| {
                Ok(InstanceLoadPoint {
                    timestamp: row.timestamp.try_into()?,
                    cpu_percent: row.cpu_average,
                    ram_percent: row.ram_average,
                    network_width_percent: row.network_average,
                })
            })
            .collect()
    }

    async fn device_activity(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<DeviceActivityPoint>> {
        let start = start.timestamp();
        let end = end.timestamp();
        let sql = format!(
            "SELECT start_window_datetime AS timestamp,
                    sum(total_requests) AS requests, sum(total_bytes) AS bytes
             FROM unit_io_resources_aggregation
             WHERE start_window_datetime >= toDateTime({start}, 'UTC')
               AND start_window_datetime <= toDateTime({end}, 'UTC')
             GROUP BY timestamp ORDER BY timestamp"
        );
        let rows: Vec<DeviceActivityRow> = self
            .connection
            .request(Self::RESOURCE_TIMEOUT, |connection| async move {
                connection.query_collect(sql).await
            })
            .await
            .context("Read public device activity")?;
        rows.into_iter()
            .map(|row| {
                Ok(DeviceActivityPoint {
                    timestamp: row.timestamp.try_into()?,
                    requests: row.requests,
                    bytes: row.bytes,
                })
            })
            .collect()
    }
}
