use std::collections::HashMap;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use klickhouse::{QueryBuilder, Row};
use uuid::Uuid;

use super::{ChDateTime, ClickHouseStore};
use crate::use_cases::instances::metering::{IoStorage, MeteredHistory, UserUsage};
use crate::use_cases::telemetry::resources::{ResourceBatch, WriteTraffic};

#[derive(Row)]
struct StoredSamples {
    unit_io_uuid: Uuid,
    stored_bytes: u64,
}

#[derive(Row)]
struct StorageRow {
    start_window_datetime: ChDateTime,
    unit_io_uuid: Uuid,
    user_uuid: Uuid,
    stored_bytes: u64,
}

#[derive(Row)]
struct UserMessages {
    user_uuid: Uuid,
    weighted_messages: u64,
}

#[derive(Row)]
struct UsageRow {
    start_window_datetime: ChDateTime,
    user_uuid: Uuid,
    weighted_messages: u64,
    stored_bytes: u64,
}

impl WriteTraffic for ClickHouseStore {
    async fn write_traffic(&self, batch: &ResourceBatch) -> Result<()> {
        self.insert_resources(batch.token, &batch.windows).await
    }
}

impl MeteredHistory for ClickHouseStore {
    async fn storage_snapshot(&self, start: DateTime<Utc>) -> Result<Vec<IoStorage>> {
        let rows: Vec<StorageRow> =
            self.connection
                .read(Self::RESOURCE_TIMEOUT, |client| async move {
                    client.query_collect(QueryBuilder::new(
                "SELECT start_window_datetime, unit_io_uuid, user_uuid, stored_bytes
                 FROM unit_io_storage_hours FINAL
                 WHERE start_window_datetime = toDateTime($1, 'UTC')"
            ).arg(start.timestamp())).await
                })
                .await
                .context("Read UnitIO storage snapshot")?;
        Ok(rows
            .into_iter()
            .map(|row| IoStorage {
                unit_io_uuid: row.unit_io_uuid,
                user_uuid: row.user_uuid,
                stored_bytes: row.stored_bytes,
            })
            .collect())
    }

    async fn day_usage(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<(DateTime<Utc>, UserUsage)>> {
        let rows: Vec<UsageRow> = self.connection.read(Self::RESOURCE_TIMEOUT, |client| async move {
            client.query_collect(QueryBuilder::new(
                "WITH toDateTime($1, 'UTC') AS from_utc, toDateTime($2, 'UTC') AS until_utc
                 SELECT start_window_datetime, user_uuid, sum(messages) AS weighted_messages, sum(bytes) AS stored_bytes
                 FROM (
                    SELECT start_window_datetime, user_uuid,
                           local_in + local_out + 2 * (external_in + external_out) AS messages, toUInt64(0) AS bytes
                    FROM unit_io_resources_aggregation
                    WHERE start_window_datetime >= from_utc AND start_window_datetime < until_utc
                      AND user_uuid != toUUID('00000000-0000-0000-0000-000000000000')
                    UNION ALL
                    SELECT start_window_datetime, user_uuid, toUInt64(0) AS messages, stored_bytes AS bytes
                    FROM unit_io_storage_hours FINAL
                    WHERE start_window_datetime >= from_utc AND start_window_datetime < until_utc
                 ) GROUP BY start_window_datetime, user_uuid ORDER BY start_window_datetime,user_uuid"
            ).arg(start.timestamp()).arg(end.timestamp())).await
        }).await.context("Read daily UnitIO usage")?;
        rows.into_iter()
            .map(|row| {
                Ok((
                    row.start_window_datetime.try_into()?,
                    UserUsage {
                        user_uuid: row.user_uuid,
                        weighted_messages: row.weighted_messages,
                        stored_bytes: row.stored_bytes,
                    },
                ))
            })
            .collect()
    }

    async fn stored_samples(&self, end: DateTime<Utc>) -> Result<HashMap<Uuid, u64>> {
        let rows: Vec<StoredSamples> = self.connection.read(Self::REQUEST_TIMEOUT, |client| async move {
            client.query_collect(QueryBuilder::new(
                "WITH toDateTime($1, 'UTC') AS cutoff
                 SELECT unit_io_uuid, sum(payload_bytes) AS stored_bytes FROM (
                    SELECT unit_io_uuid, sum(length(state)) AS payload_bytes
                    FROM n_last_entry WHERE create_datetime < cutoff GROUP BY unit_io_uuid
                    UNION ALL
                    SELECT unit_io_uuid, sum(length(state)) AS payload_bytes
                    FROM window_entry WHERE create_datetime < cutoff AND expiration_datetime > cutoff GROUP BY unit_io_uuid
                    UNION ALL
                    SELECT unit_io_uuid, sum(byteSize(state)) AS payload_bytes
                    FROM aggregation_entry WHERE end_window_datetime <= cutoff GROUP BY unit_io_uuid
                 ) GROUP BY unit_io_uuid"
            ).arg(end.timestamp())).await
        }).await.context("Read current DataPipe storage")?;
        Ok(rows
            .into_iter()
            .map(|row| (row.unit_io_uuid, row.stored_bytes))
            .collect())
    }

    async fn save_storage_snapshot(&self, start: DateTime<Utc>, rows: &[IoStorage]) -> Result<()> {
        let start_window_datetime = start.try_into()?;
        let rows = rows
            .iter()
            .map(|row| StorageRow {
                start_window_datetime,
                unit_io_uuid: row.unit_io_uuid,
                user_uuid: row.user_uuid,
                stored_bytes: row.stored_bytes,
            })
            .collect();
        self.insert("INSERT INTO unit_io_storage_hours (start_window_datetime, unit_io_uuid, user_uuid, stored_bytes) FORMAT Native",rows,Self::RESOURCE_TIMEOUT).await.context("Save UnitIO storage snapshot")
    }

    async fn messages(&self, start: DateTime<Utc>) -> Result<Vec<(Uuid, u64)>> {
        let rows: Vec<UserMessages> = self.connection.read(Self::RESOURCE_TIMEOUT, |client| async move {
            client.query_collect(QueryBuilder::new(
                "SELECT user_uuid, sum(local_in + local_out + 2 * (external_in + external_out)) AS weighted_messages
                 FROM unit_io_resources_aggregation
                 WHERE start_window_datetime = toDateTime($1, 'UTC')
                   AND user_uuid != toUUID('00000000-0000-0000-0000-000000000000')
                 GROUP BY user_uuid"
            ).arg(start.timestamp())).await
        }).await.context("Read weighted UnitIO message counts")?;
        Ok(rows
            .into_iter()
            .map(|row| (row.user_uuid, row.weighted_messages))
            .collect())
    }
}
