use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use klickhouse::{QueryBuilder, Row};
use serde::{Deserialize, de::value::StrDeserializer};
use uuid::Uuid;

use super::ClickHouseStore;
use crate::entities::telemetry::logs::{LogLevel, UnitLog};
use crate::use_cases::devices::unit_logs::{UnitLogFilter, UnitLogHistory};
use crate::use_cases::notifications::reports::UnitErrorLogs;
use crate::use_cases::pagination::{Page, Paged, SortOrder};

#[derive(Row)]
struct StoredLog {
    uuid: Uuid,
    unit_uuid: Uuid,
    level: String,
    text: String,
    create_datetime: DateTime<Utc>,
    expiration_datetime: DateTime<Utc>,
}

#[derive(Row)]
struct LogCount {
    count: u64,
}

#[derive(Row)]
struct UnitErrorCount {
    unit_uuid: Uuid,
    count: u64,
}

impl UnitErrorLogs for ClickHouseStore {
    async fn unit_error_counts(
        &self,
        units: &[Uuid],
        since: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<HashMap<Uuid, i64>> {
        let levels = [LogLevel::Error.as_wire(), LogLevel::Critical.as_wire()]
            .map(str::to_owned)
            .to_vec();
        let rows: Vec<UnitErrorCount> = self.connection.request(Self::RESOURCE_TIMEOUT, |client| async move {
            client.query_collect(QueryBuilder::new(
                "SELECT unit_uuid, count() AS count FROM unit_logs
                 WHERE has($1, unit_uuid) AND has($2, toString(level))
                 AND create_datetime >= toDateTime($3, 'UTC') AND create_datetime < toDateTime($4, 'UTC')
                 GROUP BY unit_uuid",
            ).arg(units.to_vec()).arg(levels).arg(since.timestamp()).arg(until.timestamp())).await
        }).await.context("Count recent Unit errors")?;
        rows.into_iter()
            .map(|row| {
                Ok((
                    row.unit_uuid,
                    row.count.try_into().context("Unit log count exceeds i64")?,
                ))
            })
            .collect()
    }
}

impl TryFrom<StoredLog> for UnitLog {
    type Error = anyhow::Error;

    fn try_from(log: StoredLog) -> Result<Self> {
        Ok(Self {
            uuid: log.uuid,
            unit_uuid: log.unit_uuid,
            level: LogLevel::deserialize(StrDeserializer::<serde::de::value::Error>::new(
                &log.level,
            ))
            .context("Decode Unit log level")?,
            text: log.text,
            at: log.create_datetime,
            expires_at: log.expiration_datetime,
        })
    }
}

impl UnitLogHistory for ClickHouseStore {
    async fn list(&self, filter: UnitLogFilter, page: Page) -> Result<Paged<UnitLog>> {
        let order = match filter.order {
            SortOrder::Ascending => "ASC",
            SortOrder::Descending => "DESC",
        };
        let (count, logs): (_, Vec<StoredLog>) = self.connection.request(Self::RESOURCE_TIMEOUT, move |client| async move {
            let count: LogCount = client.query_one(
                QueryBuilder::new("SELECT count() AS count FROM unit_logs WHERE unit_uuid = $1 AND has($2, toString(level))")
                    .arg(filter.uuid)
                    .arg(filter.levels.clone())
            ).await?;
            if page.limit == 0 || page.offset as u64 >= count.count {
                return Ok((count.count, Vec::new()));
            }
            let query = format!(
                "SELECT uuid, unit_uuid, toString(level) AS level, text, create_datetime, expiration_datetime
                 FROM unit_logs
                 WHERE unit_uuid = $1 AND has($2, toString(level))
                 ORDER BY create_datetime {order} LIMIT $3 OFFSET $4"
            );
            let logs = client.query_collect(
                QueryBuilder::new(&query).arg(filter.uuid).arg(filter.levels).arg(page.limit).arg(page.offset)
            ).await?;
            Ok((count.count, logs))
        }).await.context("Read Unit logs")?;
        let items = logs
            .into_iter()
            .map(UnitLog::try_from)
            .collect::<Result<_>>()?;
        Ok(Paged {
            total_count: count.try_into().context("Unit logs count exceeds i64")?,
            items,
        })
    }

    async fn all_logs(&self, unit: Uuid, maximum: u32) -> Result<Vec<UnitLog>> {
        let rows = self.connection.request(Self::RESOURCE_TIMEOUT, move |client| async move {
            client.query_collect::<StoredLog>(QueryBuilder::new(
                "SELECT uuid, unit_uuid, toString(level) AS level, text, create_datetime, expiration_datetime
                 FROM unit_logs WHERE unit_uuid = $1 ORDER BY create_datetime ASC LIMIT $2"
            ).arg(unit).arg(maximum)).await
        }).await.context("Read Unit log export")?;
        rows.into_iter().map(UnitLog::try_from).collect()
    }

    async fn clear_logs(&self, unit: Uuid) -> Result<()> {
        self.connection
            .request(Self::REQUEST_TIMEOUT, move |client| async move {
                client
                    .execute(
                        QueryBuilder::new("ALTER TABLE unit_logs DELETE WHERE unit_uuid = $1")
                            .arg(unit),
                    )
                    .await
            })
            .await
            .context("Clear Unit logs")
    }
}
use std::collections::HashMap;
