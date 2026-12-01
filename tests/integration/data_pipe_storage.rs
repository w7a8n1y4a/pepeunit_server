use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Timelike, Utc};
use klickhouse::{Client, QueryBuilder, Row};
use pepeunit::entities::instances::monitoring::InstanceResourceSample;
use pepeunit::entities::telemetry::data_pipe::{
    AggregatedPoint, Aggregation, Alert, Policy, Sample, StatePoint, ValueType,
};
use pepeunit::entities::telemetry::logs::{LogLevel, UnitLog};
use pepeunit::entities::telemetry::samples::{StoredSample, StoredState};
use pepeunit::interface_adapters::outbound::clickhouse::ClickHouseStore;
use pepeunit::use_cases::instances::monitoring::{
    InstanceResourceHistory, collection::WriteResourceHistory,
};
use pepeunit::use_cases::telemetry::buffers::{
    AggregationRecord, FlushTelemetry, LastValue, Record, TelemetryStorage, WindowRecord,
};
use pepeunit::use_cases::telemetry::process_message::TelemetryWrite;
use pepeunit::use_cases::telemetry::resources::{RecordTraffic, ResourceIncrement, ResourceWindow};
use pepeunit::use_cases::telemetry::sample_archives::SampleArchiveStore;
use tokio::sync::OnceCell;
use url::Url;
use uuid::Uuid;

#[derive(Row, Debug)]
struct RecordRow {
    state: klickhouse::Bytes,
    kind: String,
    at: DateTime<Utc>,
    max_count: u32,
    size: u32,
}

#[derive(Row, Debug)]
struct WindowRow {
    state: klickhouse::Bytes,
    kind: String,
    at: DateTime<Utc>,
    expires: DateTime<Utc>,
    size: u32,
}

#[derive(Row)]
struct AggregateRow {
    state: f64,
    kind: String,
    seconds: u32,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

#[derive(Row)]
struct LogRow {
    level: String,
    text: String,
}

#[derive(Row)]
struct Resources {
    requests: u64,
    bytes: u64,
    stored: u64,
}

#[derive(Row)]
struct AppliedMigration {
    id: String,
}

struct WindowStorage {
    clickhouse: ClickHouseStore,
    lose_first_ack: std::sync::atomic::AtomicBool,
}

impl TelemetryStorage for WindowStorage {
    async fn last_values(&self, _: &std::collections::HashMap<Uuid, LastValue>) -> Result<()> {
        bail!("Unexpected LastValue write")
    }

    async fn records(&self, _: Uuid, _: &[Record]) -> Result<()> {
        bail!("Unexpected NRecords write")
    }

    async fn window(&self, token: Uuid, rows: &[WindowRecord]) -> Result<()> {
        self.clickhouse.insert_window(token, rows).await?;
        if self
            .lose_first_ack
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            bail!("Acknowledgement lost after ClickHouse committed the batch");
        }
        Ok(())
    }

    async fn aggregation(&self, _: Uuid, _: &[AggregationRecord]) -> Result<()> {
        bail!("Unexpected aggregation write")
    }

    async fn alerts(&self, _: &[Alert]) -> Result<()> {
        bail!("Unexpected alert write")
    }
}

struct NoTraffic;

impl RecordTraffic for NoTraffic {
    fn record(&self, _: ResourceIncrement) {}
}

#[tokio::test]
#[ignore = "requires the disposable ClickHouse from make test-integration"]
async fn recovers_a_data_pipe_batch_after_storage_failure_and_a_lost_acknowledgement() -> Result<()>
{
    let (_, admin) = connect().await?;
    let database = format!("pepeunit_retry_{}", Uuid::new_v4().simple());
    let mut url = test_url()?;
    url.set_path(&database);
    let result = async {
        let store = ClickHouseStore::new(url.as_str())?;
        store.upgrade_schema().await?;
        let reader = store.open_native_client().await?;
        reader.execute("RENAME TABLE window_entry TO paused_window_entry").await?;

        let mut flush = FlushTelemetry::new(WindowStorage {
            clickhouse: store,
            lose_first_ack: true.into(),
        }, NoTraffic);
        let io = Uuid::new_v4();
        let at = Utc::now();
        for (index, value) in [b"42", b"43"].into_iter().enumerate() {
            flush.buffers.add(TelemetryWrite::Sample(io, Sample::Window {
                point: StatePoint {
                    value: Bytes::from_static(value),
                    kind: ValueType::Number,
                    at: at + TimeDelta::milliseconds(index as i64),
                },
                expires_at: at + TimeDelta::hours(1),
            }));
        }
        let unavailable = flush.execute(2).await;
        reader.execute("RENAME TABLE paused_window_entry TO window_entry").await?;
        assert!(unavailable.is_err());
        let committed = flush.execute(2).await.expect_err("The first acknowledgement is lost");
        assert!(format!("{committed:#}").contains("Acknowledgement lost"));
        flush.flush_periodic().await?;
        let rows = reader.query_collect::<WindowRow>(
            "SELECT state, toString(state_type) AS kind, create_datetime AS at, expiration_datetime AS expires_at, size
             FROM window_entry ORDER BY create_datetime",
        ).await?;
        let values = rows.into_iter().map(|row| row.state.0).collect::<Vec<_>>();
        assert_eq!(values, [b"42".to_vec(), b"43".to_vec()]);

        let archive_io = Uuid::new_v4();
        let archive = || vec![StoredSample::TimeWindow { record: StoredState {
            unit_io_uuid: archive_io,
            state: "9".to_owned(),
            kind: ValueType::Number,
            created: at.naive_utc(),
            size: 1,
        }, expiration: (at + TimeDelta::hours(1)).naive_utc() }];
        let archives = ClickHouseStore::new(url.as_str())?;
        archives.replace_samples(archive_io, Policy::TimeWindow, archive()).await?;
        let delete = format!("ALTER TABLE window_entry DELETE WHERE unit_io_uuid = '{archive_io}' SETTINGS mutations_sync = 2");
        reader.execute(delete).await?;
        archives.replace_samples(archive_io, Policy::TimeWindow, archive()).await?;
        let repeated = archives.export_samples(archive_io, Policy::TimeWindow).await?;
        assert!(
            matches!(repeated.as_slice(), [StoredSample::TimeWindow { record, .. }] if record.state == "9"),
            "Import of the same archive after deletion returned {} samples",
            repeated.len(),
        );
        Ok::<_, anyhow::Error>(())
    }.await;
    let cleanup = admin
        .execute(format!("DROP DATABASE IF EXISTS {database} SYNC"))
        .await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires the disposable ClickHouse from make test-integration"]
async fn stores_instance_resources_and_reads_network_traffic() -> Result<()> {
    let (store, _) = connect().await?;
    let at = Utc::now()
        .with_second(0)
        .and_then(|time| time.with_nanosecond(0))
        .context("Resource sample minute")?;
    store
        .append_resource_sample(InstanceResourceSample {
            create_datetime: at,
            cpu_percent: 10.0,
            ram_percent: 25.0,
            network_width_percent: 12.5,
            pu_instance_network_speed_limit: 4096,
            pg_disk_percent: 1.0,
            cc_disk_percent: 2.0,
        })
        .await?;
    let history = store.samples(at, at + TimeDelta::minutes(1)).await?;
    assert_eq!(history.len(), 1);
    let sample = &history[0];
    assert_eq!(sample.create_datetime, at);
    assert_eq!(sample.network_width_percent, 12.5);
    assert_eq!(sample.pu_instance_network_speed_limit, 4096);
    assert_eq!(
        store
            .network_traffic(at - TimeDelta::minutes(1), at)
            .await?,
        (1, 30_720.0),
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires the disposable ClickHouse from make test-integration"]
async fn initializes_rolls_back_and_restores_clickhouse_schema() -> Result<()> {
    let (_, reader) = connect().await?;
    let mut url = test_url()?;
    let database = format!("pepeunit_migration_{}", Uuid::new_v4().simple());
    url.set_path(&database);
    let result = async {
        let store = ClickHouseStore::new(url.as_str())?;
        let history = || async {
            reader.query_collect::<AppliedMigration>(format!(
                "SELECT id FROM {database}.schema_migrations ORDER BY id"
            )).await.map(|rows| rows.into_iter().map(|row| row.id).collect::<Vec<_>>())
        };
        let applied = store.upgrade_schema().await?;
        let latest = *applied.last().context("Published ClickHouse migration")?;
        assert_eq!(history().await?, applied);
        assert!(store.upgrade_schema().await?.is_empty());

        let change_state = async |state: u8| {
            let sql = format!(
                "ALTER TABLE {database}.schema_migrations UPDATE state = $1 WHERE id = $2 SETTINGS mutations_sync = 2"
            );
            reader.execute(QueryBuilder::new(&sql).arg(state).arg(latest)).await
        };
        const APPLYING: u8 = 1;
        const REVERTING: u8 = 3;
        change_state(APPLYING).await?;
        let error = store.rollback_schema().await.expect_err("An interrupted upgrade must be resumed");
        assert!(format!("{error:#}").contains("interrupted ClickHouse upgrade"));
        assert_eq!(store.upgrade_schema().await?, [latest]);
        assert_eq!(history().await?, applied);

        change_state(REVERTING).await?;
        let error = store.upgrade_schema().await.expect_err("An interrupted rollback must be resumed");
        assert!(format!("{error:#}").contains("interrupted ClickHouse rollback"));
        for revision in applied.iter().rev() {
            assert_eq!(store.rollback_schema().await?, *revision);
        }
        assert!(history().await?.is_empty());
        let tables = reader.query_collect::<AppliedMigration>(format!(
            "SELECT name AS id FROM system.tables WHERE database = '{database}' ORDER BY name"
        )).await?.into_iter().map(|row| row.id).collect::<Vec<_>>();
        assert_eq!(tables, ["schema_migrations"]);
        assert_eq!(store.upgrade_schema().await?, applied);
        assert_eq!(history().await?, applied);
        let columns = reader.query_collect::<AppliedMigration>(format!(
            "SELECT name AS id FROM system.columns WHERE database = '{database}' AND table = 'schema_migrations' ORDER BY position"
        )).await?.into_iter().map(|row| row.id).collect::<Vec<_>>();
        assert_eq!(columns, ["id", "state"]);
        Ok::<_, anyhow::Error>(())
    }.await;
    let cleanup = reader
        .execute(format!("DROP DATABASE IF EXISTS {database} SYNC"))
        .await;
    result?;
    cleanup?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires the disposable ClickHouse from make test-integration"]
async fn writes_records_and_windows_in_the_existing_schema() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (store, reader) = connect().await?;
        let record_io = Uuid::new_v4();
        let window_io = Uuid::new_v4();
        let now = Utc::now().with_nanosecond(0).context("Second precision")?;
        store.insert_records(Uuid::new_v4(), &[Record {
            unit_io_uuid: record_io,
            point: StatePoint { value: Bytes::from_static(b"42"), kind: ValueType::Number, at: now },
            max_count: 10,
        }]).await?;
        let records = reader.query_collect::<RecordRow>(
            format!("SELECT state, toString(state_type) AS kind, create_datetime AS at, max_count, size FROM n_last_entry WHERE unit_io_uuid = '{record_io}'")
        ).await?;
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(record.state.0, b"42");
        assert_eq!(record.kind, "Number");
        assert_eq!(record.at, now);
        assert_eq!(record.max_count, 10);
        assert_eq!(record.size, 2);

        let wire = Bytes::from_static(b"test\xff");
        let expiration = now + TimeDelta::hours(1);
        store.insert_window(Uuid::new_v4(), &[WindowRecord {
            unit_io_uuid: window_io,
            point: StatePoint { value: wire.clone(), kind: ValueType::Text, at: now },
            expires_at: expiration,
        }]).await?;
        let windows = reader.query_collect::<WindowRow>(
            format!("SELECT state, toString(state_type) AS kind, create_datetime AS at, expiration_datetime AS expires, size FROM window_entry WHERE unit_io_uuid = '{window_io}'")
        ).await?;
        assert_eq!(windows.len(), 1);
        let window = &windows[0];
        assert_eq!(window.state.0, wire);
        assert_eq!(window.kind, "Text");
        assert_eq!(window.at, now);
        assert_eq!(window.expires, expiration);
        assert_eq!(window.size, wire.len() as u32);
        Ok(())
    }).await?
}

#[tokio::test]
#[ignore = "requires the disposable ClickHouse from make test-integration"]
async fn stores_aggregation_logs_and_idempotent_resource_writes() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (store, reader) = connect().await?;
        let unit = Uuid::new_v4();
        let io = Uuid::new_v4();
        let now = Utc::now().with_nanosecond(0).context("Second precision")?;
        let start = now - TimeDelta::minutes(1);
        store.insert_aggregation(Uuid::new_v4(), &[AggregationRecord {
            unit_io_uuid: io,
            point: AggregatedPoint {
                start, end: now, calculated_at: now, value: 61.5, seconds: 60, function: Aggregation::Avg,
            },
        }]).await?;
        let rows = reader.query_collect::<AggregateRow>(format!(
            "SELECT state, toString(aggregation_type) AS kind, time_window_size AS seconds, start_window_datetime AS start, end_window_datetime AS end FROM aggregation_entry WHERE unit_io_uuid = '{io}'"
        )).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state, 61.5);
        assert_eq!(rows[0].kind, "Avg");
        assert_eq!(rows[0].seconds, 60);
        assert_eq!(rows[0].start, start);
        assert_eq!(rows[0].end, now);

        store.insert_logs(&[UnitLog { uuid: Uuid::new_v4(), unit_uuid: unit, level: LogLevel::Info, text: "message".to_owned(), at: now, expires_at: now + TimeDelta::hours(1) }]).await?;
        let rows = reader.query_collect::<LogRow>(
            format!("SELECT toString(level) AS level, text FROM unit_logs WHERE unit_uuid = '{unit}'")
        ).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].level, "Info");
        assert_eq!(rows[0].text, "message");

        let start = now.with_minute(0).and_then(|time| time.with_second(0)).context("Hour boundary")?;
        let window = ResourceWindow { unit_io_uuid: io, start, requests: 10, bytes: 25, data_pipe_bytes: 53 };
        let token = Uuid::new_v4();
        store.insert_resources(token, &[window]).await?;
        store.insert_resources(token, &[window]).await?;
        let rows = reader.query_collect::<Resources>(format!(
            "SELECT sum(total_requests) AS requests, sum(total_bytes) AS bytes, sum(total_datapipe_bytes_increment) AS stored FROM unit_io_resources_aggregation WHERE unit_io_uuid = '{io}'"
        )).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].requests, rows[0].bytes, rows[0].stored), (10, 25, 53));
        Ok(())
    }).await?
}

async fn connect() -> Result<(ClickHouseStore, Client)> {
    static MIGRATED: OnceCell<()> = OnceCell::const_new();
    let url = test_url()?;
    let store = ClickHouseStore::new(url.as_str())?;
    MIGRATED
        .get_or_try_init(|| async {
            store.upgrade_schema().await?;
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    let reader = store.open_native_client().await?;
    Ok((store, reader))
}

fn test_url() -> Result<Url> {
    let dsn =
        std::env::var("PEPEUNIT_TEST_CLICKHOUSE_URL").context("Set the isolated ClickHouse DSN")?;
    let url = Url::parse(&dsn)?;
    ensure!(
        url.host_str() == Some("clickhouse") && url.path() == "/pepeunit_test",
        "Use the disposable ClickHouse from make test-integration"
    );
    Ok(url)
}
