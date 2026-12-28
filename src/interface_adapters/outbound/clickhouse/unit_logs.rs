use std::collections::HashMap;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use klickhouse::{QueryBuilder, Row, Value};
use uuid::Uuid;

use super::{
    ClickHouseStore,
    samples::{RECORDS_TABLE, WINDOW_TABLE},
};
use crate::entities::telemetry::logs::{LogLevel, LogOutput, LogSamples, LogTopic, UnitLog};
use crate::use_cases::devices::unit_logs::UnitLogHistory;
use crate::use_cases::notifications::reports::UnitErrorLogs;
use crate::use_cases::pagination::{Page, Paged, SortOrder};

#[derive(Clone, Copy, PartialEq, Eq)]
enum LogTable {
    TimeWindow,
    NRecords,
}

impl LogTable {
    fn for_topic(topic: &LogTopic) -> Option<Self> {
        match topic.samples {
            LogSamples::TimeWindow => Some(Self::TimeWindow),
            LogSamples::NRecords => Some(Self::NRecords),
            LogSamples::LastValue { .. } => None,
        }
    }

    fn entries(self, topic_arg: usize) -> String {
        const DEVICE_DATE: &str = "^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ][0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?([Zz]|[+-][0-9]{2}:[0-9]{2})?$";
        let minimum = LogOutput::MIN_DEVICE_TIMESTAMP * 1000;
        let (table, expiration, retained) = match self {
            Self::TimeWindow => (
                WINDOW_TABLE,
                "toNullable(expiration_datetime)",
                " AND expiration_datetime > now()",
            ),
            Self::NRecords => (RECORDS_TABLE, "CAST(NULL AS Nullable(DateTime))", ""),
        };
        format!(
            "WITH JSONExtractString(entry, 'create_datetime') AS device_time,
                  if(match(device_time, '{DEVICE_DATE}'),
                     parseDateTime64BestEffortOrNull(device_time, 3, 'UTC'), NULL) AS device_at
             SELECT unit_io_uuid, create_datetime AS received, {expiration} AS expires,
                    sipHash128(state) AS batch_key, position,
                    JSONExtractString(entry, 'level') AS level, JSONExtractString(entry, 'text') AS text,
                    coalesce(if(device_at >= fromUnixTimestamp64Milli({minimum}, 'UTC'), device_at, NULL),
                             addSeconds(create_datetime, toInt64(position) - 1)) AS at
             FROM {table}
             ARRAY JOIN JSONExtractArrayRaw(state) AS entry, arrayEnumerate(JSONExtractArrayRaw(state)) AS position
             PREWHERE unit_io_uuid IN ${topic_arg}{retained}"
        )
    }
}

#[derive(Row)]
struct StoredLog {
    uuid: Uuid,
    level: String,
    text: String,
    at: DateTime<Utc>,
    expires: Option<DateTime<Utc>>,
    total_count: u64,
}

#[derive(Row)]
struct LogCount {
    count: u64,
}

#[derive(Row)]
struct TopicErrorCount {
    unit_io_uuid: Uuid,
    count: u64,
}

impl UnitLogHistory for ClickHouseStore {
    async fn list(
        &self,
        topic: LogTopic,
        levels: Vec<String>,
        order: SortOrder,
        page: Page,
    ) -> Result<Paged<UnitLog>> {
        self.read_logs(topic, levels, order, page, true).await
    }

    async fn all_logs(&self, topic: LogTopic, maximum: u32) -> Result<Vec<UnitLog>> {
        let logs = self
            .read_logs(
                topic,
                LogLevel::ALL.map(|level| level.as_wire().to_owned()).into(),
                SortOrder::Ascending,
                Page {
                    offset: 0,
                    limit: maximum.try_into().context("Log export page limit")?,
                },
                false,
            )
            .await?;
        Ok(logs.items)
    }
}

impl ClickHouseStore {
    async fn read_logs(
        &self,
        topic: LogTopic,
        mut levels: Vec<String>,
        order: SortOrder,
        page: Page,
        counted: bool,
    ) -> Result<Paged<UnitLog>> {
        levels.retain(|level| LogLevel::from_wire(level).is_some());
        if levels.is_empty() {
            return Ok(Paged {
                total_count: 0,
                items: Vec::new(),
            });
        }
        let Some(table) = LogTable::for_topic(&topic) else {
            let mut items = topic.last_logs();
            items.retain(|log| levels.iter().any(|level| level == log.level.as_wire()));
            items.sort_by_key(|log| log.at);
            if order == SortOrder::Descending {
                items.reverse();
            }
            return Ok(Paged {
                total_count: items.len() as i64,
                items: items
                    .into_iter()
                    .skip(usize::try_from(page.offset).unwrap_or(usize::MAX))
                    .take(page.limit as usize)
                    .collect(),
            });
        };
        let direction = match order {
            SortOrder::Ascending => "ASC",
            SortOrder::Descending => "DESC",
        };
        let entries = table.entries(1);
        let topic_id = Value::Tuple(vec![Value::Uuid(topic.unit_io_uuid)]);
        let (count, rows) = self
            .connection
            .request(Self::RESOURCE_TIMEOUT, move |client| async move {
                let total = if counted { "count() OVER ()" } else { "toUInt64(0)" };
                let query = format!(
                    "SELECT reinterpretAsUUID(sipHash128(unit_io_uuid, received, batch_key, position,
                                ifNull(expires, toDateTime(0)), occurrence)) AS uuid,
                            level, text, at, expires, {total} AS total_count
                     FROM (
                         SELECT *, row_number() OVER (PARTITION BY received, batch_key, expires, position) AS occurrence
                         FROM ({entries}) WHERE has($2, level)
                     )
                     ORDER BY at {direction}, received {direction}, batch_key {direction},
                              expires {direction}, occurrence {direction}, position {direction}
                     LIMIT $3 OFFSET $4"
                );
                let rows = if page.limit == 0 {
                    Vec::new()
                } else {
                    client.query_collect::<StoredLog>(
                        QueryBuilder::new(&query)
                            .arg(topic_id.clone())
                            .arg(levels.clone())
                            .arg(page.limit)
                            .arg(page.offset),
                    ).await?
                };
                let count = match (counted, rows.first()) {
                    (false, _) => rows.len() as u64,
                    (true, Some(row)) => row.total_count,
                    (true, None) if page.offset == 0 && page.limit > 0 => 0,
                    (true, None) => {
                        let query = format!("SELECT count() AS count FROM ({entries}) WHERE has($2, level)");
                        let total: LogCount = client.query_one(QueryBuilder::new(&query).arg(topic_id).arg(levels)).await?;
                        total.count
                    }
                };
                Ok((count, rows))
            })
            .await
            .context("Read Unit logs from DataPipe")?;
        let items = rows
            .into_iter()
            .map(|row| {
                Ok(UnitLog {
                    uuid: row.uuid,
                    unit_uuid: topic.unit_uuid,
                    level: LogLevel::from_wire(&row.level).context("Decode Unit log level")?,
                    text: row.text,
                    at: row.at,
                    expires_at: row.expires,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Paged {
            total_count: count.try_into().context("Unit log count exceeds i64")?,
            items,
        })
    }
}

impl UnitErrorLogs for ClickHouseStore {
    async fn unit_error_counts(
        &self,
        topics: &[LogTopic],
        since: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<HashMap<Uuid, i64>> {
        let levels = LogLevel::ERRORS.map(LogLevel::as_wire);
        let mut counts = HashMap::new();
        for topic in topics {
            if matches!(topic.samples, LogSamples::LastValue { .. }) {
                let count = topic
                    .last_logs()
                    .into_iter()
                    .filter(|log| {
                        levels.contains(&log.level.as_wire()) && log.at >= since && log.at < until
                    })
                    .count();
                counts.insert(topic.unit_uuid, count as i64);
            }
        }
        let mut units = HashMap::new();
        let mut queries = Vec::new();
        let mut groups = Vec::new();
        for table in [LogTable::TimeWindow, LogTable::NRecords] {
            let mut ids = Vec::new();
            for topic in topics
                .iter()
                .filter(|topic| LogTable::for_topic(topic) == Some(table))
            {
                units.insert(topic.unit_io_uuid, topic.unit_uuid);
                ids.push(Value::Uuid(topic.unit_io_uuid));
            }
            if ids.is_empty() {
                continue;
            }
            queries.push(format!(
                "SELECT unit_io_uuid, count() AS count FROM ({})
                 WHERE has($1, level) AND at >= fromUnixTimestamp64Milli($2) AND at < fromUnixTimestamp64Milli($3)
                 GROUP BY unit_io_uuid",
                table.entries(4 + groups.len())
            ));
            groups.push(Value::Tuple(ids));
        }
        if queries.is_empty() {
            return Ok(counts);
        }
        let query = queries.join(" UNION ALL ");
        let rows = self
            .connection
            .request(Self::RESOURCE_TIMEOUT, |client| async move {
                client
                    .query_collect::<TopicErrorCount>(
                        QueryBuilder::new(&query)
                            .arg(levels.map(str::to_owned).to_vec())
                            .arg(since.timestamp_millis())
                            .arg(until.timestamp_millis())
                            .args(groups),
                    )
                    .await
            })
            .await
            .context("Count recent Unit errors from DataPipe")?;
        for row in rows {
            let count = row.count.try_into().context("Unit log count exceeds i64")?;
            counts.insert(units[&row.unit_io_uuid], count);
        }
        Ok(counts)
    }
}
