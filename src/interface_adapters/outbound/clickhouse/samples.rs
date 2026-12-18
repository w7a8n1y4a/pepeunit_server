use anyhow::{Context, Result, bail, ensure};
use chrono::{NaiveDateTime, Timelike};
use futures_util::TryStreamExt;
use klickhouse::{Bytes, Client, QueryBuilder, Row, ToSql, Value};
use num_traits::ToPrimitive;
use uuid::Uuid;

use super::{AggregationRow, ClickHouseStore, InsertDeduplication, NLastRow, WindowRow};
use crate::entities::telemetry::data_pipe::{Aggregation, Policy, ValueType};
use crate::entities::telemetry::samples::{SampleTime, StoredSample, StoredState};
use crate::use_cases::devices::unit_management::UnitHistory;
use crate::use_cases::pagination::{Page, Paged, SortOrder};
use crate::use_cases::telemetry::sample_archives::SampleArchiveStore;
use crate::use_cases::telemetry::samples::{CHART_POINT_BYTES, SampleFilter, SampleHistory};

pub(super) const RECORDS_TABLE: &str = "n_last_entry";
pub(super) const WINDOW_TABLE: &str = "window_entry";
const AGGREGATION_TABLE: &str = "aggregation_entry";
const DATE_TIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S";
const DATE_TIME_FRACTION_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.6f";

#[derive(Row)]
struct StateRow {
    unit_io_uuid: Uuid,
    sample_state: String,
    kind: String,
    created: String,
    size: u32,
}

#[derive(Row)]
struct RecordsRow {
    #[klickhouse(flatten)]
    state: StateRow,
    max_count: u32,
}

#[derive(Row)]
struct TimeWindowRow {
    #[klickhouse(flatten)]
    state: StateRow,
    expiration: String,
}

#[derive(Row)]
struct AggregateRow {
    unit_io_uuid: Uuid,
    state: f64,
    kind: String,
    time_window_size: u32,
    created: String,
    start: String,
    end: String,
}

#[derive(Row)]
struct SampleCount {
    count: u64,
}

struct SampleConditions {
    clause: String,
    arguments: Vec<Value>,
}

enum SampleSelection {
    Counted(Page),
    Page(Page),
    ChartPage(Page),
    Chart(ChartBuckets),
}

struct ChartBuckets {
    timestamp: &'static str,
    start: i64,
    width: i64,
    maximum: i32,
}

impl ChartBuckets {
    fn new(filter: &SampleFilter, maximum: i32) -> Result<Self> {
        let (timestamp, from, to) = if filter.policy == Policy::Aggregation {
            (
                "end_window_datetime",
                filter.start_aggregation.as_ref(),
                filter.end_aggregation.as_ref(),
            )
        } else {
            (
                "create_datetime",
                filter.created_from.as_ref(),
                filter.created_until.as_ref(),
            )
        };
        let millis = |value: Option<&SampleTime>| {
            value
                .and_then(SampleTime::utc)
                .map(|value| value.and_utc().timestamp_millis())
        };
        let start = millis(from).context("Missing start for chart query")?;
        let end = millis(to).context("Missing end for chart query")?;
        ensure!(maximum > 0 && end >= start, "Invalid DataPipe chart range");
        let duration = end - start + 1;
        let width = (duration - 1) / i64::from(maximum) + 1;
        Ok(Self {
            timestamp,
            start,
            width,
            maximum,
        })
    }

    fn limit(&self) -> String {
        format!(
            "LIMIT 1 BY intDiv(toUnixTimestamp64Milli({}) - {}, {}) LIMIT {}",
            self.timestamp, self.start, self.width, self.maximum,
        )
    }
}

impl StateRow {
    const COLUMNS: &str = "unit_io_uuid, state AS sample_state, toString(state_type) AS kind,
        toString(create_datetime) AS created, size";

    fn chart_columns() -> String {
        format!(
            "unit_io_uuid, if(length(state) <= {CHART_POINT_BYTES}, state, '') AS sample_state,
             toString(state_type) AS kind, toString(create_datetime) AS created,
             toUInt32(length(state)) AS size",
        )
    }

    fn into_state(self) -> Result<StoredState> {
        Ok(StoredState {
            unit_io_uuid: self.unit_io_uuid,
            state: self.sample_state,
            kind: ValueType::from_wire(&self.kind).context("Decode DataPipe state type")?,
            created: sample_datetime(&self.created)?,
            size: self.size,
        })
    }
}

impl TryFrom<RecordsRow> for StoredSample {
    type Error = anyhow::Error;

    fn try_from(row: RecordsRow) -> Result<Self> {
        Ok(Self::NRecords {
            record: row.state.into_state()?,
            max_count: row.max_count,
        })
    }
}

impl TryFrom<TimeWindowRow> for StoredSample {
    type Error = anyhow::Error;

    fn try_from(row: TimeWindowRow) -> Result<Self> {
        Ok(Self::TimeWindow {
            record: row.state.into_state()?,
            expiration: sample_datetime(&row.expiration)?,
        })
    }
}

impl TryFrom<AggregateRow> for StoredSample {
    type Error = anyhow::Error;

    fn try_from(row: AggregateRow) -> Result<Self> {
        ensure!(row.state.is_finite(), "Invalid DataPipe aggregate value");
        Ok(Self::Aggregation {
            unit_io_uuid: row.unit_io_uuid,
            state: row.state,
            kind: Aggregation::from_wire(&row.kind).context("Decode DataPipe aggregation type")?,
            time_window_size: row.time_window_size,
            created: sample_datetime(&row.created)?,
            start: sample_datetime(&row.start)?,
            end: sample_datetime(&row.end)?,
        })
    }
}

impl SampleHistory for ClickHouseStore {
    async fn list_samples(
        &self,
        filter: SampleFilter,
        cutoff: Option<NaiveDateTime>,
        page: Page,
    ) -> Result<Paged<StoredSample>> {
        let (count, items) = self
            .stored_samples(&filter, cutoff, SampleSelection::Counted(page))
            .await?;
        Ok(Paged {
            total_count: count
                .context("Missing DataPipe sample count")?
                .try_into()
                .context("DataPipe sample count exceeds i64")?,
            items,
        })
    }

    async fn list_sample_rows(
        &self,
        filter: SampleFilter,
        cutoff: Option<NaiveDateTime>,
        page: Page,
    ) -> Result<Vec<StoredSample>> {
        let (_, items) = self
            .stored_samples(&filter, cutoff, SampleSelection::ChartPage(page))
            .await?;
        Ok(items)
    }

    async fn list_chart_sample_rows(
        &self,
        filter: SampleFilter,
        cutoff: NaiveDateTime,
        maximum: i32,
    ) -> Result<(Vec<StoredSample>, bool)> {
        let buckets = ChartBuckets::new(&filter, maximum)?;
        let cutoff = Some(cutoff);
        let (_, rows) = self
            .stored_samples(
                &filter,
                cutoff,
                SampleSelection::ChartPage(Page {
                    offset: 0,
                    limit: maximum.saturating_add(1),
                }),
            )
            .await?;
        if rows.len() <= maximum as usize {
            return Ok((rows, false));
        }
        let (_, rows) = self
            .stored_samples(&filter, cutoff, SampleSelection::Chart(buckets))
            .await?;
        Ok((rows, true))
    }

    async fn clear_samples(&self, uuid: Uuid) -> Result<()> {
        self.connection
            .request(Self::REQUEST_TIMEOUT, move |client| async move {
                Self::clear_unit_samples(&client, uuid, false).await
            })
            .await
            .context("Clear DataPipe history")
    }
}

impl SampleArchiveStore for ClickHouseStore {
    async fn export_samples(
        &self,
        uuid: Uuid,
        policy: Policy,
        maximum: u32,
    ) -> Result<Vec<StoredSample>> {
        let filter = SampleFilter {
            uuid,
            policy,
            search: None,
            aggregation_types: Aggregation::ALL
                .map(|kind| kind.as_wire().to_owned())
                .to_vec(),
            time_window_size: None,
            start_aggregation: None,
            end_aggregation: None,
            created_from: None,
            created_until: None,
            relative_time: None,
            order: SortOrder::Ascending,
        };
        let (_, items) = self
            .stored_samples(
                &filter,
                None,
                SampleSelection::Page(Page {
                    offset: 0,
                    limit: i32::try_from(maximum).context("CSV export page limit")?,
                }),
            )
            .await?;
        Ok(items)
    }

    async fn replace_samples(
        &self,
        uuid: Uuid,
        policy: Policy,
        items: Vec<StoredSample>,
    ) -> Result<()> {
        let prepared = ImportedSamples::prepare(uuid, policy, items)?;
        self.connection
            .request_session(Self::REQUEST_TIMEOUT, move |session| async move {
                let deduplication = session
                    .insert_deduplication(InsertDeduplication::Disabled)
                    .await?;
                Self::clear_unit_samples(&session.client, uuid, false).await?;
                prepared.insert(&session.client, deduplication).await
            })
            .await
            .context("Replace DataPipe history")
    }
}

impl ClickHouseStore {
    pub async fn clear_log_samples(&self, uuid: Uuid) -> Result<()> {
        self.connection
            .request(Self::REQUEST_TIMEOUT, move |client| async move {
                Self::clear_unit_samples(&client, uuid, true).await
            })
            .await
            .context("Clear Unit log history before replay")
    }

    async fn stored_samples(
        &self,
        filter: &SampleFilter,
        cutoff: Option<NaiveDateTime>,
        selection: SampleSelection,
    ) -> Result<(Option<u64>, Vec<StoredSample>)> {
        let conditions = SampleConditions::new(filter, cutoff)?;
        let order = match filter.order {
            SortOrder::Ascending => "ASC",
            SortOrder::Descending => "DESC",
        };
        let chart = matches!(
            selection,
            SampleSelection::Chart(_) | SampleSelection::ChartPage(_)
        )
        .then(StateRow::chart_columns);
        let state_columns = chart.as_deref().unwrap_or(StateRow::COLUMNS);
        match filter.policy {
            Policy::NRecords => {
                let select = format!(
                    "SELECT {}, max_count FROM (
                        SELECT *, row_number() OVER (ORDER BY create_datetime ASC) AS entry_order
                        FROM {RECORDS_TABLE} WHERE unit_io_uuid = $1
                     ) {} ORDER BY entry_order {order}",
                    state_columns, conditions.clause,
                );
                self.read_samples::<RecordsRow>(RECORDS_TABLE, conditions, &select, selection)
                    .await
            }
            Policy::TimeWindow => {
                let select = format!(
                    "SELECT {}, toString(expiration_datetime) AS expiration FROM {WINDOW_TABLE}
                     {} ORDER BY create_datetime {order}",
                    state_columns, conditions.clause,
                );
                self.read_samples::<TimeWindowRow>(WINDOW_TABLE, conditions, &select, selection)
                    .await
            }
            Policy::Aggregation => {
                let select = format!(
                    "SELECT unit_io_uuid, state, toString(aggregation_type) AS kind, time_window_size,
                        toString(create_datetime) AS created, toString(start_window_datetime) AS start,
                        toString(end_window_datetime) AS end FROM {AGGREGATION_TABLE}
                     {} ORDER BY create_datetime {order}",
                    conditions.clause,
                );
                self.read_samples::<AggregateRow>(AGGREGATION_TABLE, conditions, &select, selection)
                    .await
            }
            Policy::LastValue => bail!("LastValue is stored with the UnitIO"),
        }
    }

    async fn clear_unit_samples(client: &Client, uuid: Uuid, wait: bool) -> klickhouse::Result<()> {
        let settings = if wait {
            " SETTINGS mutations_sync = 1"
        } else {
            ""
        };
        for table in [RECORDS_TABLE, WINDOW_TABLE, AGGREGATION_TABLE] {
            let query = format!("ALTER TABLE {table} DELETE WHERE unit_io_uuid IN ($1){settings}");
            client.execute(QueryBuilder::new(&query).arg(uuid)).await?;
        }
        Ok(())
    }
}

impl UnitHistory for ClickHouseStore {
    async fn clear(&self, topics: &[Uuid]) -> Result<()> {
        const DELETE_BATCH: usize = 16_384;
        const MAX_DELETE_QUERY_SIZE: usize = 1024 * 1024;
        for batch in topics.chunks(DELETE_BATCH) {
            let ids = Value::Tuple(batch.iter().copied().map(Value::Uuid).collect());
            self.connection
                .request(Self::REQUEST_TIMEOUT, move |client| async move {
                    for table in [
                        RECORDS_TABLE,
                        WINDOW_TABLE,
                        AGGREGATION_TABLE,
                        "unit_io_resources_aggregation",
                    ] {
                        let query = format!("ALTER TABLE {table} DELETE WHERE unit_io_uuid IN $1");
                        let mut response = client
                            .query_raw(
                                QueryBuilder::new(&query).arg(ids.clone()),
                                Some(
                                    [("max_query_size".into(), MAX_DELETE_QUERY_SIZE.to_string())]
                                        .into(),
                                ),
                            )
                            .await?;
                        while response.try_next().await?.is_some() {}
                    }
                    Ok(())
                })
                .await
                .context("Remove Unit history from ClickHouse")?;
        }
        Ok(())
    }
}

impl ClickHouseStore {
    async fn read_samples<R>(
        &self,
        table: &str,
        conditions: SampleConditions,
        select: &str,
        selection: SampleSelection,
    ) -> Result<(Option<u64>, Vec<StoredSample>)>
    where
        R: Row + TryInto<StoredSample, Error = anyhow::Error> + Send + 'static,
    {
        let count_page = match &selection {
            SampleSelection::Counted(page) => Some((page.offset, page.limit)),
            _ => None,
        };
        let limit = match selection {
            SampleSelection::Page(Page { limit: 0, .. })
            | SampleSelection::ChartPage(Page { limit: 0, .. }) => return Ok((None, Vec::new())),
            SampleSelection::Counted(page)
            | SampleSelection::Page(page)
            | SampleSelection::ChartPage(page) => {
                format!("LIMIT {} OFFSET {}", page.limit, page.offset)
            }
            SampleSelection::Chart(buckets) => buckets.limit(),
        };
        let count_query = count_page
            .map(|_| format!("SELECT count() AS count FROM {table} {}", conditions.clause));
        let count = count_page
            .zip(count_query.as_deref())
            .map(|((offset, limit), query)| {
                (
                    QueryBuilder::new(query).args(conditions.arguments.clone()),
                    offset,
                    limit,
                )
            });
        let select = format!("{select} {limit}");
        let select = QueryBuilder::new(&select).args(conditions.arguments);
        let (count, rows) = self
            .connection
            .read(Self::REQUEST_TIMEOUT, |client| {
                let count = count.clone();
                let select = select.clone();
                async move {
                    let total = if let Some((count, offset, limit)) = count {
                        let total: SampleCount = client.query_one(count).await?;
                        if limit == 0 || offset as u64 >= total.count {
                            return Ok((Some(total.count), Vec::new()));
                        }
                        Some(total.count)
                    } else {
                        None
                    };
                    let rows = client.query_collect::<R>(select).await?;
                    Ok((total, rows))
                }
            })
            .await
            .context("Read DataPipe history")?;
        let items = rows
            .into_iter()
            .map(TryInto::try_into)
            .collect::<Result<_>>()?;
        Ok((count, items))
    }
}

enum ImportedSamples {
    Records(Vec<NLastRow>),
    Windows(Vec<WindowRow>),
    Aggregates(Vec<AggregationRow>),
}

impl ImportedSamples {
    const BATCH_SIZE: usize = 5000;

    fn prepare(uuid: Uuid, policy: Policy, samples: Vec<StoredSample>) -> Result<Self> {
        match policy {
            Policy::NRecords => samples
                .into_iter()
                .map(|sample| match sample {
                    StoredSample::NRecords { record, max_count } if record.unit_io_uuid == uuid => {
                        Ok(NLastRow {
                            unit_io_uuid: uuid,
                            state: Bytes(record.state.into_bytes()),
                            state_type: ClickHouseStore::state_type(record.kind),
                            create_datetime: ClickHouseStore::milliseconds(
                                record.created.and_utc(),
                            ),
                            max_count,
                            size: record.size,
                        })
                    }
                    _ => bail!("Invalid NRecords CSV sample"),
                })
                .collect::<Result<_>>()
                .map(Self::Records),
            Policy::TimeWindow => samples
                .into_iter()
                .map(|sample| match sample {
                    StoredSample::TimeWindow { record, expiration }
                        if record.unit_io_uuid == uuid =>
                    {
                        Ok(WindowRow {
                            unit_io_uuid: uuid,
                            state: Bytes(record.state.into_bytes()),
                            state_type: ClickHouseStore::state_type(record.kind),
                            create_datetime: ClickHouseStore::milliseconds(
                                record.created.and_utc(),
                            ),
                            expiration_datetime: expiration.and_utc().try_into()?,
                            size: record.size,
                        })
                    }
                    _ => bail!("Invalid TimeWindow CSV sample"),
                })
                .collect::<Result<_>>()
                .map(Self::Windows),
            Policy::Aggregation => samples
                .into_iter()
                .map(|sample| match sample {
                    StoredSample::Aggregation {
                        unit_io_uuid,
                        state,
                        kind,
                        time_window_size,
                        created,
                        start,
                        end,
                    } if unit_io_uuid == uuid => Ok(AggregationRow {
                        unit_io_uuid: uuid,
                        state,
                        aggregation_type: ClickHouseStore::aggregation_type(kind),
                        time_window_size,
                        create_datetime: ClickHouseStore::milliseconds(created.and_utc()),
                        start_window_datetime: ClickHouseStore::milliseconds(start.and_utc()),
                        end_window_datetime: ClickHouseStore::milliseconds(end.and_utc()),
                    }),
                    _ => bail!("Invalid Aggregation CSV sample"),
                })
                .collect::<Result<_>>()
                .map(Self::Aggregates),
            Policy::LastValue => bail!("LastValue import is unavailable"),
        }
    }

    async fn insert(self, client: &Client, deduplication: &str) -> klickhouse::Result<()> {
        match self {
            Self::Records(rows) => Self::send(client, RECORDS_TABLE, deduplication, rows).await,
            Self::Windows(rows) => Self::send(client, WINDOW_TABLE, deduplication, rows).await,
            Self::Aggregates(rows) => {
                Self::send(client, AGGREGATION_TABLE, deduplication, rows).await
            }
        }
    }

    async fn send<R: Row + Send + Sync + 'static>(
        client: &Client,
        table: &str,
        deduplication: &str,
        rows: Vec<R>,
    ) -> klickhouse::Result<()> {
        let query = format!("INSERT INTO {table} SETTINGS {deduplication} FORMAT Native");
        let mut rows = rows.into_iter();
        while rows.len() != 0 {
            let batch = rows.by_ref().take(Self::BATCH_SIZE).collect::<Vec<_>>();
            client.insert_native_block(&query, batch).await?;
        }
        Ok(())
    }
}

impl SampleConditions {
    fn new(filter: &SampleFilter, cutoff: Option<NaiveDateTime>) -> Result<Self> {
        let mut conditions = Self {
            clause: "WHERE unit_io_uuid = $1".into(),
            arguments: vec![filter.uuid.to_sql(None)?],
        };
        if filter.policy == Policy::Aggregation {
            if filter.aggregation_types.is_empty() {
                conditions.clause.push_str(" AND 0");
            } else {
                let values = filter
                    .aggregation_types
                    .iter()
                    .map(|kind| kind.clone().to_sql(None))
                    .collect::<klickhouse::Result<_>>()?;
                conditions.add("aggregation_type IN", Value::Tuple(values))?;
            }
            if let Some(size) = &filter.time_window_size {
                match size.to_u32() {
                    Some(value) => conditions.add("time_window_size =", value)?,
                    None => conditions.clause.push_str(" AND 0"),
                }
            }
            conditions.time("end_window_datetime >=", filter.start_aggregation.as_ref())?;
            conditions.time("end_window_datetime <=", filter.end_aggregation.as_ref())?;
        } else if let Some(search) = filter.search.as_ref().filter(|search| !search.is_empty()) {
            conditions.add("state ILIKE", format!("%{search}%"))?;
        }
        conditions.time("create_datetime >=", filter.created_from.as_ref())?;
        conditions.time("create_datetime <=", filter.created_until.as_ref())?;
        if let Some(local) = cutoff {
            conditions.time(
                "create_datetime >=",
                Some(&SampleTime {
                    local,
                    offset: None,
                }),
            )?;
        }
        Ok(conditions)
    }

    fn time(&mut self, predicate: &'static str, value: Option<&SampleTime>) -> Result<()> {
        if let Some(value) = value {
            let utc = value
                .utc()
                .context("DataPipe timestamp is outside the supported range")?;
            let pattern = if utc.nanosecond() == 0 {
                DATE_TIME_FORMAT
            } else {
                DATE_TIME_FRACTION_FORMAT
            };
            self.arguments
                .push(utc.format(pattern).to_string().to_sql(None)?);
            self.clause.push_str(&format!(
                " AND {predicate} toDateTime64(${}, 6, 'UTC')",
                self.arguments.len()
            ));
        }
        Ok(())
    }

    fn add(&mut self, predicate: &'static str, value: impl ToSql) -> Result<()> {
        self.arguments.push(value.to_sql(None)?);
        self.clause
            .push_str(&format!(" AND {predicate} ${}", self.arguments.len()));
        Ok(())
    }
}

fn sample_datetime(text: &str) -> Result<NaiveDateTime> {
    NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")
        .context("Decode DataPipe sample timestamp")
}
