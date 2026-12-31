mod metering;
mod monitoring;
mod samples;
mod schema;
mod unit_logs;

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use klickhouse::{
    Bytes, Client, ClientOptions, DateTime as ChDateTime, DateTime64, KlickhouseError, Row, Tz,
    Value,
};
use tokio::sync::{Mutex, OnceCell};
use url::Url;
use uuid::Uuid;

use crate::entities::telemetry::data_pipe::{Aggregation, StatePoint, ValueType};
use crate::use_cases::telemetry::buffers::{AggregationRecord, Record, WindowRecord};
use crate::use_cases::telemetry::resources::{ResourceHistory, ResourceWindow, TrafficHistory};

#[derive(Clone)]
pub struct ClickHouseStore {
    connection: Arc<NativeConnection>,
}

struct NativeConnection {
    host: String,
    port: u16,
    options: ClientOptions,
    session: Mutex<Option<Arc<NativeSession>>>,
}

struct NativeSession {
    client: Client,
    supports_deduplication_mode: OnceCell<bool>,
}

enum InsertDeduplication {
    Enabled,
    Disabled,
}

#[derive(Row)]
struct DeduplicationSupport {
    supported: u8,
}

#[derive(Row)]
struct NLastRow {
    unit_io_uuid: Uuid,
    state: Bytes,
    state_type: Value,
    create_datetime: DateTime64<3>,
    max_count: u32,
    size: u32,
}

#[derive(Row)]
struct WindowRow {
    unit_io_uuid: Uuid,
    state: Bytes,
    state_type: Value,
    create_datetime: DateTime64<3>,
    expiration_datetime: ChDateTime,
    size: u32,
}

#[derive(Row)]
struct AggregationRow {
    unit_io_uuid: Uuid,
    state: f64,
    aggregation_type: Value,
    time_window_size: u32,
    create_datetime: DateTime64<3>,
    start_window_datetime: DateTime64<3>,
    end_window_datetime: DateTime64<3>,
}

#[derive(Row)]
struct ResourcesRow {
    unit_io_uuid: Uuid,
    start_window_datetime: ChDateTime,
    total_requests: u64,
    total_bytes: u64,
    total_datapipe_bytes_increment: u64,
    user_uuid: Uuid,
    local_in: u64,
    local_out: u64,
    external_in: u64,
    external_out: u64,
}

#[derive(Row)]
struct ResourceHistoryRow {
    start_window_datetime: ChDateTime,
    end_window_datetime: ChDateTime,
    requests: u64,
    bytes: u64,
    data_pipe_bytes: u64,
}

impl TrafficHistory for ClickHouseStore {
    async fn list(&self, uuid: Uuid, at: DateTime<Utc>) -> Result<Vec<ResourceHistory>> {
        let seconds = at.timestamp();
        let query = format!(
            "WITH toDateTime({seconds}, 'UTC') AS current_time
             SELECT start_window_datetime, end_window_datetime,
                    sum(total_requests) AS requests, sum(total_bytes) AS bytes,
                    sum(total_datapipe_bytes_increment) AS data_pipe_bytes
             FROM unit_io_resources_aggregation
             WHERE unit_io_uuid = toUUID('{uuid}')
                   AND start_window_datetime <= current_time
                   AND end_window_datetime + INTERVAL 90 DAY > current_time
             GROUP BY start_window_datetime, end_window_datetime
             ORDER BY start_window_datetime"
        );
        let rows: Vec<ResourceHistoryRow> = self
            .connection
            .request(Self::RESOURCE_TIMEOUT, |connection| async move {
                connection.query_collect(query).await
            })
            .await
            .context("Read UnitIO resource windows")?;
        rows.into_iter()
            .map(|row| {
                Ok(ResourceHistory {
                    start: DateTime::from_timestamp(row.start_window_datetime.1.into(), 0)
                        .context("Invalid UnitIO window start")?,
                    end: DateTime::from_timestamp(row.end_window_datetime.1.into(), 0)
                        .context("Invalid UnitIO window end")?,
                    requests: row.requests,
                    bytes: row.bytes,
                    data_pipe_bytes: row.data_pipe_bytes,
                })
            })
            .collect()
    }
}

impl ClickHouseStore {
    const NATIVE_PORT: u16 = 9000;
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
    const RESOURCE_TIMEOUT: Duration = Duration::from_secs(10);

    pub fn new(dsn: &str) -> Result<Self> {
        let url = Url::parse(dsn).context("Parse ClickHouse URL")?;
        ensure!(
            url.scheme() == "clickhouse" || url.scheme().starts_with("clickhouse+"),
            "Invalid ClickHouse URL scheme"
        );
        let database = url.path().trim_start_matches('/');
        let options = ClientOptions {
            username: Self::decode(url.username())?,
            password: Self::decode(url.password().unwrap_or_default())?,
            default_database: if database.is_empty() {
                "default".into()
            } else {
                database.to_owned()
            },
            settings: [
                ("network_compression_method".into(), "LZ4".into()),
                (
                    "max_execution_time".into(),
                    Self::REQUEST_TIMEOUT.as_secs().to_string(),
                ),
            ]
            .into(),
            ..ClientOptions::default()
        };
        let host = url
            .host()
            .context("ClickHouse URL requires a host")?
            .to_string();
        let host = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_owned();
        let port = url.port().unwrap_or(Self::NATIVE_PORT);
        let connection = Arc::new(NativeConnection {
            host,
            port,
            options,
            session: Mutex::new(None),
        });
        Ok(Self { connection })
    }

    pub async fn open_native_client(&self) -> Result<Client> {
        self.connection
            .connect()
            .await
            .context("Connect to ClickHouse")
    }

    pub async fn check(&self) -> Result<()> {
        self.connection
            .request(Self::REQUEST_TIMEOUT, |connection| async move {
                connection.execute("SELECT 1").await
            })
            .await
            .context("Verify ClickHouse connection")
    }

    pub async fn insert_records(&self, token: Uuid, records: &[Record]) -> Result<()> {
        let rows = records
            .iter()
            .map(|record| {
                let (state, state_type, size) = Self::state_columns(&record.point)?;
                Ok(NLastRow {
                    unit_io_uuid: record.unit_io_uuid,
                    state,
                    state_type,
                    size,
                    create_datetime: Self::milliseconds(record.point.at),
                    max_count: record.max_count,
                })
            })
            .collect::<Result<_>>()?;
        self.insert_telemetry("n_last_entry", token, rows).await
    }

    pub async fn insert_window(&self, token: Uuid, records: &[WindowRecord]) -> Result<()> {
        let rows = records
            .iter()
            .map(|record| {
                let (state, state_type, size) = Self::state_columns(&record.point)?;
                Ok(WindowRow {
                    unit_io_uuid: record.unit_io_uuid,
                    state,
                    state_type,
                    size,
                    create_datetime: Self::milliseconds(record.point.at),
                    expiration_datetime: record.expires_at.try_into()?,
                })
            })
            .collect::<Result<_>>()?;
        self.insert_telemetry("window_entry", token, rows).await
    }

    pub async fn insert_aggregation(
        &self,
        token: Uuid,
        records: &[AggregationRecord],
    ) -> Result<()> {
        let rows = records
            .iter()
            .map(|record| {
                let point = &record.point;
                AggregationRow {
                    unit_io_uuid: record.unit_io_uuid,
                    state: point.value,
                    aggregation_type: Self::aggregation_type(point.function),
                    time_window_size: point.seconds,
                    create_datetime: Self::milliseconds(point.calculated_at),
                    start_window_datetime: Self::milliseconds(point.start),
                    end_window_datetime: Self::milliseconds(point.end),
                }
            })
            .collect();
        self.insert_telemetry("aggregation_entry", token, rows)
            .await
    }

    pub async fn insert_resources(&self, token: Uuid, windows: &[ResourceWindow]) -> Result<()> {
        let rows = windows
            .iter()
            .map(|window| {
                Ok(ResourcesRow {
                    unit_io_uuid: window.unit_io_uuid,
                    start_window_datetime: window.start.try_into()?,
                    total_requests: window.requests,
                    total_bytes: window.bytes,
                    total_datapipe_bytes_increment: window.data_pipe_bytes,
                    user_uuid: window.user_uuid,
                    local_in: window.messages.local_in,
                    local_out: window.messages.local_out,
                    external_in: window.messages.external_in,
                    external_out: window.messages.external_out,
                })
            })
            .collect::<Result<_>>()?;
        let query = format!(
            "INSERT INTO unit_io_resources_aggregation
                (unit_io_uuid, start_window_datetime, total_requests, total_bytes, total_datapipe_bytes_increment,
                 user_uuid, local_in, local_out, external_in, external_out)
             SETTINGS insert_deduplicate = 1, insert_deduplication_token = '{token}' FORMAT Native"
        );
        self.insert(&query, rows, Self::RESOURCE_TIMEOUT).await
    }

    pub async fn clean_n_last_records(&self) -> Result<()> {
        self.connection.request(Self::REQUEST_TIMEOUT, |connection| async move {
            connection.execute(
                "ALTER TABLE n_last_entry
                 DELETE WHERE (unit_io_uuid, create_datetime) IN (
                    SELECT unit_io_uuid, create_datetime
                    FROM (
                        SELECT unit_io_uuid, create_datetime,
                            ROW_NUMBER() OVER (PARTITION BY unit_io_uuid ORDER BY create_datetime DESC) AS row_num,
                            max_count
                        FROM n_last_entry
                    )
                    WHERE row_num > max_count
                 )",
            ).await
        }).await.context("Clean DataPipe NRecords")
    }

    async fn insert_telemetry<T: Row + Send + Sync + 'static>(
        &self,
        table: &'static str,
        token: Uuid,
        rows: Vec<T>,
    ) -> Result<()> {
        self.connection
            .request_session(Self::REQUEST_TIMEOUT, |session| async move {
                let deduplication = session
                    .insert_deduplication(InsertDeduplication::Enabled)
                    .await?;
                let query = format!(
                    "INSERT INTO {table} SETTINGS {deduplication}, \
                     insert_deduplication_token = '{token}' FORMAT Native"
                );
                session.client.insert_native_block(&query, rows).await
            })
            .await
            .context("Insert ClickHouse rows")
    }

    async fn insert<T: Row + Send + Sync + 'static>(
        &self,
        query: &str,
        rows: Vec<T>,
        timeout: Duration,
    ) -> Result<()> {
        self.connection
            .request(timeout, |connection| async move {
                connection.insert_native_block(query, rows).await
            })
            .await
            .context("Insert ClickHouse rows")
    }

    fn state_columns(point: &StatePoint) -> Result<(Bytes, Value, u32)> {
        let state = Bytes(point.value.to_vec());
        let size =
            u32::try_from(point.value.len()).context("DataPipe state size exceeds UInt32")?;
        Ok((state, Self::state_type(point.kind), size))
    }

    fn state_type(kind: ValueType) -> Value {
        Value::Enum8(match kind {
            ValueType::Number => 1,
            ValueType::Text => 2,
        })
    }

    fn aggregation_type(kind: Aggregation) -> Value {
        Value::Enum8(match kind {
            Aggregation::Avg => 1,
            Aggregation::Min => 2,
            Aggregation::Max => 3,
            Aggregation::Sum => 4,
        })
    }

    fn milliseconds(time: DateTime<Utc>) -> DateTime64<3> {
        DateTime64(Tz::UTC, time.timestamp_millis() as u64)
    }

    fn decode(value: &str) -> Result<String> {
        Ok(percent_encoding::percent_decode_str(value)
            .decode_utf8()
            .context("Invalid ClickHouse credential encoding")?
            .into_owned())
    }
}

impl NativeConnection {
    async fn connect(&self) -> klickhouse::Result<Client> {
        Client::connect((&*self.host, self.port), self.options.clone()).await
    }

    async fn request<T, F>(
        &self,
        timeout: Duration,
        operation: impl FnOnce(Client) -> F,
    ) -> Result<T>
    where
        F: Future<Output = klickhouse::Result<T>>,
    {
        self.request_session(timeout, |session| operation(session.client.clone()))
            .await
    }

    async fn read<T, F>(&self, timeout: Duration, operation: impl Fn(Client) -> F) -> Result<T>
    where
        F: Future<Output = klickhouse::Result<T>>,
    {
        let started = Instant::now();
        let result = self.request(timeout, &operation).await;
        if let Err(error) = &result
            && let Some(KlickhouseError::ProtocolError(message)) =
                error.downcast_ref::<KlickhouseError>()
            && matches!(
                message.as_str(),
                "failed to send query: channel closed"
                    | "failed to receive blocks from upstream: channel closed"
            )
        {
            let remaining = timeout.saturating_sub(started.elapsed());
            if !remaining.is_zero() {
                return self
                    .request(remaining, operation)
                    .await
                    .context("Retry ClickHouse read after connection loss");
            }
        }
        result
    }

    async fn request_session<T, F>(
        &self,
        timeout: Duration,
        operation: impl FnOnce(Arc<NativeSession>) -> F,
    ) -> Result<T>
    where
        F: Future<Output = klickhouse::Result<T>>,
    {
        let mut current = self.session.lock().await;
        let result = tokio::time::timeout(timeout, async {
            if current.is_none() {
                *current = Some(Arc::new(NativeSession {
                    client: self.connect().await?,
                    supports_deduplication_mode: OnceCell::new(),
                }));
            }
            let session = current
                .as_ref()
                .cloned()
                .context("Missing ClickHouse connection")?;
            operation(session).await.map_err(anyhow::Error::new)
        })
        .await;
        match result {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => {
                *current = None;
                Err(error)
            }
            Err(error) => {
                *current = None;
                Err(error.into())
            }
        }
    }
}

impl NativeSession {
    async fn insert_deduplication(
        &self,
        mode: InsertDeduplication,
    ) -> klickhouse::Result<&'static str> {
        let supports_mode = self
            .supports_deduplication_mode
            .get_or_try_init(|| async {
                self.client
                    .query_one::<DeduplicationSupport>(
                        "SELECT toUInt8(count() > 0) AS supported FROM system.settings \
                         WHERE name = 'deduplicate_insert'",
                    )
                    .await
                    .map(|row| row.supported != 0)
            })
            .await?;
        Ok(match (*supports_mode, mode) {
            (true, InsertDeduplication::Enabled) => "deduplicate_insert = 'enable'",
            (true, InsertDeduplication::Disabled) => "deduplicate_insert = 'disable'",
            (false, InsertDeduplication::Enabled) => "insert_deduplicate = 1",
            (false, InsertDeduplication::Disabled) => "insert_deduplicate = 0",
        })
    }
}
