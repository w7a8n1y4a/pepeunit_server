use std::{sync::Arc, time::Duration};

use crate::entities::instances::monitoring::InstanceResourceSample;
use crate::entities::telemetry::data_pipe::{
    AggregatedPoint, Aggregation, Alert, Policy, Sample, StatePoint, ValueType,
};
use crate::entities::telemetry::logs::{LogSamples, LogTopic};
use crate::entities::telemetry::samples::{SampleTime, StoredSample, StoredState};
use crate::interface_adapters::outbound::clickhouse::ClickHouseStore;
use crate::use_cases::devices::unit_logs::UnitLogHistory;
use crate::use_cases::instances::{
    monitoring::{InstanceResourceHistory, collection::WriteResourceHistory},
    public_resources::ReadPublicInstanceResources,
};
use crate::use_cases::notifications::reports::UnitErrorLogs;
use crate::use_cases::pagination::{Page, SortOrder};
use crate::use_cases::telemetry::buffers::{
    AggregationRecord, FlushMode, FlushTelemetry, LastValue, Record, TelemetryStorage, WindowRecord,
};
use crate::use_cases::telemetry::process_message::TelemetryWrite;
use crate::use_cases::telemetry::resources::{RecordTraffic, ResourceIncrement, ResourceWindow};
use crate::use_cases::telemetry::sample_archives::SampleArchiveStore;
use crate::use_cases::telemetry::samples::{SampleFilter, SampleHistory};
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use chrono::{DateTime, DurationRound, TimeDelta, Timelike, Utc};
use klickhouse::{Client, QueryBuilder, Row};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    sync::{OnceCell, oneshot},
    time::{sleep, timeout},
};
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
            flush.pending.add(TelemetryWrite::Sample(io, Uuid::nil(), Sample::Window {
                point: StatePoint {
                    value: Bytes::from_static(value),
                    kind: ValueType::Number,
                    at: at + TimeDelta::milliseconds(index as i64),
                },
                expires_at: at + TimeDelta::hours(1),
            }));
        }
        assert!(flush.pending.prepare(FlushMode::Batch(2)));
        let unavailable = flush.execute().await;
        reader.execute("RENAME TABLE paused_window_entry TO window_entry").await?;
        assert!(unavailable.is_err());
        let committed = flush.execute().await.expect_err("The first acknowledgement is lost");
        assert!(format!("{committed:#}").contains("Acknowledgement lost"));
        flush.execute().await?;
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
        let repeated = archives.export_samples(archive_io, Policy::TimeWindow, 1000).await?;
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

async fn dense_dashboard_history_retains_early_and_late_time_buckets() -> Result<()> {
    let (store, _) = connect().await?;
    let uuid = Uuid::new_v4();
    let start = (Utc::now() - TimeDelta::minutes(2))
        .with_nanosecond(0)
        .context("Chart start")?;
    let sources = [-2, 0, 5, 75, 90, 105].map(|seconds| WindowRecord {
        user_uuid: Uuid::nil(),
        unit_io_uuid: uuid,
        point: StatePoint {
            value: Bytes::from(seconds.to_string()),
            kind: ValueType::Number,
            at: start + TimeDelta::seconds(seconds),
        },
        expires_at: start + TimeDelta::hours(1),
    });
    store.insert_window(Uuid::new_v4(), &sources).await?;
    let filter = || {
        let mut filter = SampleFilter::latest(uuid, Policy::TimeWindow);
        filter.created_from = Some(SampleTime {
            local: start.naive_utc(),
            offset: None,
        });
        filter.created_until = Some(SampleTime {
            local: (start + TimeDelta::seconds(100)).naive_utc(),
            offset: None,
        });
        filter
    };
    let (sampled, truncated) = store
        .list_chart_sample_rows(filter(), start.naive_utc(), 2)
        .await?;
    assert!(truncated);
    assert!(matches!(
        sampled.as_slice(),
        [StoredSample::TimeWindow { record: late, .. }, StoredSample::TimeWindow { record: early, .. }]
            if late.state == "90" && early.state == "5"
    ));
    let (complete, truncated) = store
        .list_chart_sample_rows(filter(), start.naive_utc(), 4)
        .await?;
    assert!(!truncated);
    assert_eq!(complete.len(), 4);
    Ok(())
}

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
            network_rx_bytes_per_second: 384.0,
            network_tx_bytes_per_second: 128.0,
            pu_instance_network_monthly_traffic_limit: 1_000_000_000,
            pu_instance_network_traffic_reset_day: 2,
            pg_used_bytes: 10,
            cc_used_bytes: 40,
            pu_instance_pg_size_limit: 1000,
            pu_instance_cc_size_limit: 2000,
            is_calibration: false,
        })
        .await?;
    let history = store.samples(at, at + TimeDelta::minutes(1)).await?;
    assert_eq!(history.len(), 1);
    let sample = &history[0];
    assert_eq!(sample.create_datetime, at);
    assert_eq!(sample.network_width_percent, 12.5);
    assert_eq!(sample.network_rx_bytes_per_second, 384.0);
    assert_eq!(sample.network_tx_bytes_per_second, 128.0);
    assert_eq!(
        sample.pu_instance_network_monthly_traffic_limit,
        1_000_000_000
    );
    assert_eq!(sample.pu_instance_network_traffic_reset_day, 2);
    assert_eq!(sample.pg_used_bytes + sample.cc_used_bytes, 50);
    assert_eq!(
        sample.pu_instance_pg_size_limit + sample.pu_instance_cc_size_limit,
        3000
    );
    assert!(!sample.is_calibration);
    assert_eq!(sample.pu_instance_network_speed_limit, 4096);
    assert_eq!(
        store
            .network_traffic(at - TimeDelta::minutes(1), at)
            .await?,
        (1, 30_720.0),
    );
    Ok(())
}

async fn public_instance_resources_sum_all_activity_and_preserve_gaps() -> Result<()> {
    let (_, admin) = connect().await?;
    let mut url = test_url()?;
    let schema = format!("pepeunit_public_resources_{}", Uuid::new_v4().simple());
    url.set_path(&schema);
    let result = async {
        let history = ClickHouseStore::new(url.as_str())?;
        history.upgrade_schema().await?;
        let hour = Utc::now().duration_trunc(TimeDelta::hours(1))?;
        let now = hour + TimeDelta::minutes(15);
        let first = hour - TimeDelta::hours(167);
        let readings = ReadPublicInstanceResources::new(history.clone());
        for (timestamp, cpu, ram) in [
            (first - TimeDelta::minutes(1), 99.0, 99.0),
            (first, 10.0, f64::NAN),
            (first + TimeDelta::minutes(1), 30.0, -1.0),
            (first + TimeDelta::hours(2), 50.0, 60.0),
            (now + TimeDelta::minutes(1), 99.0, 99.0),
        ] {
            history
                .append_resource_sample(InstanceResourceSample {
                    create_datetime: timestamp,
                    cpu_percent: cpu,
                    ram_percent: ram,
                    network_width_percent: 120.0,
                    pu_instance_network_speed_limit: 4096,
                    pg_disk_percent: 25.0,
                    cc_disk_percent: 30.0,
                    ..Default::default()
                })
                .await?;
        }
        let empty = readings.execute(now).await?;
        assert!(empty.device_activity.is_empty());
        assert_eq!(empty.range_start, first);
        assert_eq!(empty.range_end, hour + TimeDelta::hours(1));
        assert_eq!(empty.instance_load.len(), 2);
        let load = &empty.instance_load[0];
        assert_eq!(load.timestamp, first);
        assert_eq!(
            (
                load.cpu_percent,
                load.ram_percent,
                load.network_width_percent,
                load.pg_disk_percent,
                load.cc_disk_percent
            ),
            (Some(20.0), None, Some(120.0), Some(25.0), Some(30.0))
        );
        assert_eq!(
            empty.instance_load[1].timestamp,
            first + TimeDelta::hours(2)
        );

        let rows: Vec<_> = [
            (first - TimeDelta::hours(1), 50),
            (first, 2),
            (first, 3),
            (hour, 7),
            (hour + TimeDelta::hours(1), 50),
        ]
        .into_iter()
        .map(|(start, requests)| ResourceWindow {
            unit_io_uuid: Uuid::new_v4(),
            start,
            requests,
            bytes: requests * 10,
            data_pipe_bytes: requests * 20,
            ..Default::default()
        })
        .collect();
        history.insert_resources(Uuid::new_v4(), &rows).await?;
        assert!(Arc::ptr_eq(&empty, &readings.execute(now).await?));

        let report = ReadPublicInstanceResources::new(history)
            .execute(now)
            .await?;
        let activity: Vec<_> = report
            .device_activity
            .iter()
            .map(|point| {
                (
                    point.timestamp,
                    point.requests,
                    point.bytes,
                    point.data_pipe_bytes,
                )
            })
            .collect();
        assert_eq!(activity, [(first, 5, 50, 100), (hour, 7, 70, 140)]);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let cleanup = admin
        .execute(format!("DROP DATABASE IF EXISTS {schema} SYNC"))
        .await;
    result?;
    cleanup?;
    Ok(())
}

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
        let legacy = reader.query_collect::<AppliedMigration>(format!(
            "SELECT name AS id FROM system.tables WHERE database = '{database}' AND name = 'unit_logs'"
        )).await?;
        assert!(legacy.is_empty());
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

async fn writes_records_and_windows_in_the_existing_schema() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (store, reader) = connect().await?;
        let record_io = Uuid::new_v4();
        let window_io = Uuid::new_v4();
        let now = Utc::now().with_nanosecond(0).context("Second precision")?;
        store.insert_records(Uuid::new_v4(), &[Record {
            user_uuid: Uuid::nil(),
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
            user_uuid: Uuid::nil(),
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

async fn reads_data_pipe_samples_after_the_cached_clickhouse_connection_closes() -> Result<()> {
    let (writer, _) = connect().await?;
    let unit_io_uuid = Uuid::new_v4();
    let now = Utc::now();
    writer
        .insert_window(
            Uuid::new_v4(),
            &[WindowRecord {
                user_uuid: Uuid::nil(),
                unit_io_uuid,
                point: StatePoint {
                    value: Bytes::from_static(b"42"),
                    kind: ValueType::Number,
                    at: now,
                },
                expires_at: now + TimeDelta::hours(1),
            }],
        )
        .await?;

    let mut url = test_url()?;
    let upstream = ("clickhouse", url.port().unwrap_or(9000));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    url.set_host(Some("127.0.0.1"))?;
    url.set_port(Some(listener.local_addr()?.port()))
        .map_err(|()| anyhow::anyhow!("Set the disposable ClickHouse proxy port"))?;
    let history = ClickHouseStore::new(url.as_str())?;
    let (disconnect, close) = oneshot::channel();
    let (closed, disconnected) = oneshot::channel();
    let proxy = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await?;
        let mut server = TcpStream::connect(upstream).await?;
        tokio::select! {
            result = copy_bidirectional(&mut client, &mut server) => {
                result?;
                bail!("The initial ClickHouse connection closed early");
            }
            _ = close => {}
        }
        drop((client, server));
        closed.send(()).ok();

        let (mut client, _) = listener.accept().await?;
        let mut server = TcpStream::connect(upstream).await?;
        copy_bidirectional(&mut client, &mut server).await?;
        Ok::<_, anyhow::Error>(())
    });
    let read = || {
        history.list_samples(
            SampleFilter::latest(unit_io_uuid, Policy::TimeWindow),
            None,
            Page {
                offset: 0,
                limit: 1,
            },
        )
    };
    let result = timeout(Duration::from_secs(10), async {
        assert_eq!(read().await?.total_count, 1);
        disconnect
            .send(())
            .map_err(|()| anyhow::anyhow!("Close the first ClickHouse connection"))?;
        disconnected.await?;
        sleep(Duration::from_millis(50)).await;
        let page = read().await?;
        assert_eq!(page.total_count, 1);
        assert!(matches!(
            page.items.as_slice(),
            [StoredSample::TimeWindow { record, .. }] if record.state == "42"
        ));
        Ok::<_, anyhow::Error>(())
    })
    .await;
    proxy.abort();
    result?
}

async fn stores_aggregation_and_idempotent_resource_writes() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (store, reader) = connect().await?;
        let io = Uuid::new_v4();
        let now = Utc::now().with_nanosecond(0).context("Second precision")?;
        let start = now - TimeDelta::minutes(1);
        store.insert_aggregation(Uuid::new_v4(), &[AggregationRecord {
            user_uuid: Uuid::nil(),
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

        let start = now.with_minute(0).and_then(|time| time.with_second(0)).context("Hour boundary")?;
        let window = ResourceWindow { unit_io_uuid: io, start, requests: 10, bytes: 25, data_pipe_bytes: 53, ..Default::default() };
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

async fn unit_logs_project_retained_batches_before_filtering_and_pagination() -> Result<()> {
    let (store, _) = connect().await?;
    let unit_uuid = Uuid::new_v4();
    let unit_io_uuid = Uuid::new_v4();
    let now = Utc::now().with_nanosecond(0).context("Second precision")?;
    let device_time = now - TimeDelta::minutes(1);
    let expires_at = now + TimeDelta::days(1);
    let offset = chrono::FixedOffset::east_opt(3 * 3600).context("Device time zone")?;
    let state = serde_json::json!([
        {"level": "Error", "text": "first\nline", "create_datetime": device_time.with_timezone(&offset).to_rfc3339()},
        {"level": "Info", "text": "second", "create_datetime": now.naive_utc().to_string()},
        {"level": "Warning", "text": "third"},
        {"level": "Warning", "text": "fourth", "create_datetime": "1970-01-01T00:00:00.432Z"},
        {"level": "Warning", "text": "fifth", "create_datetime": "03:04:05"},
    ]).to_string();
    let point = |at| StatePoint {
        value: Bytes::copy_from_slice(state.as_bytes()),
        kind: ValueType::Text,
        at,
    };
    let window = |at, expires_at| WindowRecord {
        user_uuid: Uuid::nil(),
        unit_io_uuid,
        point: point(at),
        expires_at,
    };
    store
        .insert_window(
            Uuid::new_v4(),
            &[
                window(now, expires_at),
                window(now, expires_at),
                window(now - TimeDelta::days(2), now - TimeDelta::days(1)),
            ],
        )
        .await?;
    let topic = |samples| LogTopic {
        unit_uuid,
        unit_io_uuid,
        samples,
    };
    let page = store
        .list(
            topic(LogSamples::TimeWindow),
            vec!["Error".into()],
            SortOrder::Descending,
            Page {
                offset: 1,
                limit: 1,
            },
        )
        .await?;
    assert_eq!(page.total_count, 2);
    assert_eq!(page.items[0].at, device_time);
    assert_eq!(page.items[0].text, "first\nline");
    assert_eq!(page.items[0].expires_at, Some(expires_at));
    for (level, offset, limit, total) in
        [("Error", 0, 0, 2), ("Warning", 6, 3, 6), ("Debug", 0, 1, 0)]
    {
        let empty = store
            .list(
                topic(LogSamples::TimeWindow),
                vec![level.into()],
                SortOrder::Ascending,
                Page { offset, limit },
            )
            .await?;
        assert_eq!(empty.total_count, total);
        assert!(empty.items.is_empty());
    }
    let export = store.all_logs(topic(LogSamples::TimeWindow), 10).await?;
    assert_eq!(export.len(), 10);
    assert!(export.iter().all(|log| log.unit_uuid == unit_uuid));
    assert_eq!(export.iter().filter(|log| log.at == now).count(), 2);
    for (text, position) in [("third", 2), ("fourth", 3), ("fifth", 4)] {
        let at = now + TimeDelta::seconds(position);
        assert_eq!(
            export
                .iter()
                .filter(|log| log.text == text && log.at == at)
                .count(),
            2
        );
    }
    assert_eq!(
        export
            .iter()
            .map(|log| log.uuid)
            .collect::<std::collections::HashSet<_>>()
            .len(),
        export.len()
    );
    assert!(export.iter().any(|log| log.uuid == page.items[0].uuid));

    let another_io = Uuid::new_v4();
    let another_unit = Uuid::new_v4();
    let records = [unit_io_uuid, another_io].map(|unit_io_uuid| Record {
        user_uuid: Uuid::nil(),
        unit_io_uuid,
        point: point(now),
        max_count: 2,
    });
    store.insert_records(Uuid::new_v4(), &records).await?;
    let mixed = [
        topic(LogSamples::TimeWindow),
        LogTopic {
            unit_uuid: another_unit,
            unit_io_uuid: another_io,
            samples: LogSamples::NRecords,
        },
    ];
    let counts = store
        .unit_error_counts(&mixed, now - TimeDelta::days(1), now)
        .await?;
    assert_eq!(counts.len(), 2);
    assert_eq!(counts.get(&unit_uuid), Some(&2));
    assert_eq!(counts.get(&another_unit), Some(&1));
    for (samples, expected_count) in [
        (LogSamples::TimeWindow, 2),
        (LogSamples::NRecords, 1),
        (
            LogSamples::LastValue {
                state: state.clone(),
                at: now,
            },
            1,
        ),
    ] {
        let topic = topic(samples);
        let counts = store
            .unit_error_counts(std::slice::from_ref(&topic), now - TimeDelta::days(1), now)
            .await?;
        assert_eq!(counts.get(&unit_uuid), Some(&expected_count));
        let page = store
            .list(
                topic,
                vec!["Error".into()],
                SortOrder::Ascending,
                Page {
                    offset: 0,
                    limit: 20,
                },
            )
            .await?;
        assert_eq!(page.total_count, expected_count);
    }
    let latest = topic(LogSamples::LastValue { state, at: now }).last_logs();
    assert_eq!(
        latest[2..].iter().map(|log| log.at).collect::<Vec<_>>(),
        [2, 3, 4].map(|position| now + TimeDelta::seconds(position)),
    );
    Ok(())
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

cases! {
    async recovers_a_data_pipe_batch_after_storage_failure_and_a_lost_acknowledgement,
    async dense_dashboard_history_retains_early_and_late_time_buckets,
    async stores_instance_resources_and_reads_network_traffic,
    async public_instance_resources_sum_all_activity_and_preserve_gaps,
    async initializes_rolls_back_and_restores_clickhouse_schema,
    async writes_records_and_windows_in_the_existing_schema,
    async reads_data_pipe_samples_after_the_cached_clickhouse_connection_closes,
    async stores_aggregation_and_idempotent_resource_writes,
    async unit_logs_project_retained_batches_before_filtering_and_pagination,
}
