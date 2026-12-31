use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use tokio::{
    sync::{Notify, mpsc, oneshot},
    time::timeout,
};
use uuid::Uuid;

use crate::entities::telemetry::data_pipe::{Alert, Sample, StatePoint, ValueType};
use crate::frameworks::data_pipe::{DataPipe, LogResetRequest, WriteRequest};
use crate::use_cases::telemetry::{
    buffers::{
        AggregationRecord, FlushMode, FlushTelemetry, LastValue, Record, TelemetryStorage,
        WindowRecord,
    },
    process_message::TelemetryWrite,
    resources::{RecordTraffic, ResourceIncrement, ResourceWindows},
};

#[derive(Clone, Debug, PartialEq, Eq)]
struct Attempt {
    token: Uuid,
    values: Vec<Bytes>,
}

#[derive(Default)]
struct InterruptedWindowStorage {
    attempts: Mutex<Vec<Attempt>>,
    interrupted: Notify,
    resume: Notify,
    records: AtomicU64,
    recorded: Notify,
}

impl TelemetryStorage for Arc<InterruptedWindowStorage> {
    async fn last_values(&self, _: &HashMap<Uuid, LastValue>) -> Result<()> {
        bail!("Unexpected LastValue write")
    }

    async fn records(&self, _: Uuid, rows: &[Record]) -> Result<()> {
        self.records.fetch_add(rows.len() as u64, Ordering::Relaxed);
        self.recorded.notify_one();
        Ok(())
    }

    async fn window(&self, token: Uuid, records: &[WindowRecord]) -> Result<()> {
        let first = {
            let mut attempts = self.attempts.lock().unwrap();
            attempts.push(Attempt {
                token,
                values: records
                    .iter()
                    .map(|record| record.point.value.clone())
                    .collect(),
            });
            attempts.len() == 1
        };
        if first {
            self.interrupted.notify_one();
            self.resume.notified().await;
            bail!("Window write interrupted");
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

#[derive(Clone, Default)]
struct StoredBytes(Arc<AtomicU64>);

impl RecordTraffic for StoredBytes {
    fn record(&self, increment: ResourceIncrement) {
        self.0
            .fetch_add(increment.data_pipe_bytes, Ordering::Relaxed);
    }
}

async fn retries_the_same_batch_with_a_bounded_queue_and_drains_on_close() -> Result<()> {
    let storage = Arc::new(InterruptedWindowStorage::default());
    let traffic = StoredBytes::default();
    let (tx, rx) = mpsc::channel(1);
    let writer = tokio::spawn(DataPipe::write_effects(
        rx,
        storage.clone(),
        traffic.clone(),
        2,
        Duration::from_secs(60),
    ));
    let io = Uuid::new_v4();
    let at = Utc::now();
    tx.send(window_write(io, at, b"1")).await?;
    tx.send(window_write(io, at, b"2")).await?;
    timeout(Duration::from_secs(3), storage.interrupted.notified()).await?;
    assert_eq!(traffic.0.load(Ordering::Relaxed), 0);

    tx.send(window_write(io, at, b"3")).await?;
    timeout(Duration::from_secs(3), tx.send(window_write(io, at, b"4"))).await??;
    assert!(
        timeout(Duration::from_millis(100), tx.reserve())
            .await
            .is_err()
    );
    drop(tx);
    storage.resume.notify_one();
    timeout(Duration::from_secs(5), writer).await???;

    let attempts = storage.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0], attempts[1]);
    assert_eq!(
        attempts[1].values,
        [Bytes::from_static(b"1"), Bytes::from_static(b"2")]
    );
    assert_eq!(
        attempts[2].values,
        [Bytes::from_static(b"3"), Bytes::from_static(b"4")],
    );
    assert_ne!(attempts[1].token, attempts[2].token);
    assert_eq!(
        traffic.0.load(Ordering::Relaxed),
        4 * ResourceIncrement::DATA_PIPE_SAMPLE_BYTES
    );
    Ok(())
}

async fn writes_other_policies_while_one_commit_waits_and_only_retries_failed_rows() -> Result<()> {
    let storage = Arc::new(InterruptedWindowStorage::default());
    let io = Uuid::new_v4();
    let at = Utc::now();
    let WriteRequest::Persist(window) = window_write(io, at, b"1") else {
        unreachable!();
    };
    let mut flush = FlushTelemetry::new(storage.clone(), StoredBytes::default());
    flush.pending.add(window);
    flush.pending.add(TelemetryWrite::Sample(
        io,
        Uuid::nil(),
        Sample::Records {
            point: StatePoint {
                value: Bytes::from_static(b"2"),
                kind: ValueType::Number,
                at,
            },
            max_count: 10,
        },
    ));
    assert!(flush.pending.prepare(FlushMode::Batch(1)));
    let task = tokio::spawn(async move {
        assert!(flush.execute().await.is_err());
        flush.execute().await
    });
    timeout(Duration::from_secs(3), storage.interrupted.notified()).await?;
    timeout(Duration::from_secs(3), storage.recorded.notified()).await?;
    assert_eq!(storage.records.load(Ordering::Relaxed), 1);
    storage.resume.notify_one();
    timeout(Duration::from_secs(3), task).await???;
    assert_eq!(storage.records.load(Ordering::Relaxed), 1);
    let attempts = storage.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0], attempts[1]);
    Ok(())
}

async fn clearing_logs_discards_buffered_and_delayed_samples_only_for_that_output() -> Result<()> {
    let storage = Arc::new(InterruptedWindowStorage::default());
    storage.resume.notify_one();
    let (tx, rx) = mpsc::channel(8);
    let writer = tokio::spawn(DataPipe::write_effects(
        rx,
        storage.clone(),
        StoredBytes::default(),
        8,
        Duration::from_secs(60),
    ));
    let log = Uuid::new_v4();
    let other = Uuid::new_v4();
    let before = Utc::now() - TimeDelta::seconds(1);
    tx.send(window_write(log, before, b"buffered")).await?;
    tx.send(window_write(other, before, b"other output"))
        .await?;

    let (completed, result) = oneshot::channel();
    let clearing_storage = storage.clone();
    tx.send(WriteRequest::ClearLogs(LogResetRequest {
        uuid: log,
        clear: Box::new(move || {
            Box::pin(async move {
                assert!(clearing_storage.attempts.lock().unwrap().is_empty());
                Ok(())
            })
        }),
        completed,
    }))
    .await?;
    timeout(Duration::from_secs(3), result).await???;

    tx.send(window_write(log, before, b"delayed")).await?;
    tx.send(window_write(
        log,
        Utc::now() + TimeDelta::milliseconds(1),
        b"replay",
    ))
    .await?;
    drop(tx);
    timeout(Duration::from_secs(5), writer).await???;
    let attempts = storage.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0], attempts[1]);
    assert_eq!(
        attempts[0].values,
        [
            Bytes::from_static(b"other output"),
            Bytes::from_static(b"replay")
        ],
    );
    Ok(())
}

fn window_write(io: Uuid, at: DateTime<Utc>, value: &'static [u8]) -> WriteRequest {
    WriteRequest::Persist(TelemetryWrite::Sample(
        io,
        Uuid::nil(),
        Sample::Window {
            point: StatePoint {
                value: Bytes::from_static(value),
                kind: ValueType::Number,
                at,
            },
            expires_at: at + TimeDelta::hours(1),
        },
    ))
}

fn resource_batches_count_distinct_unit_io_hours() -> Result<()> {
    let mut windows = ResourceWindows::default();
    let io = Uuid::new_v4();
    let at = DateTime::UNIX_EPOCH;
    let increment = |at| ResourceIncrement {
        unit_io_uuid: io,
        at,
        requests: 1,
        bytes: 10,
        data_pipe_bytes: 0,
        ..Default::default()
    };
    for _ in 0..3 {
        windows.add(increment(at));
    }
    assert!(!windows.ready(2));
    windows.add(increment(at + TimeDelta::hours(1)));
    assert!(windows.ready(2));
    let mut batch = windows.take().expect("Both resource windows are pending");
    batch.windows.sort_unstable_by_key(|window| window.start);
    assert_eq!(batch.windows.len(), 2);
    assert_eq!(batch.windows[0].requests, 3);
    assert_eq!(batch.windows[0].bytes, 30);
    assert_eq!(batch.windows[1].requests, 1);
    assert!(!windows.ready(1));
    Ok(())
}

async fn billing_flush_retries_same_token_without_merging_distinct_payers() -> Result<()> {
    use crate::use_cases::telemetry::resources::{
        MessageCounts, ResourceBatch, ResourceMeter, WriteTraffic,
    };
    type Attempt = (Uuid, Vec<(Uuid, u64)>);
    #[derive(Default)]
    struct Sink(Mutex<Vec<Attempt>>);
    impl WriteTraffic for Sink {
        async fn write_traffic(&self, batch: &ResourceBatch) -> Result<()> {
            let mut rows = batch
                .windows
                .iter()
                .map(|row| (row.user_uuid, row.messages.external_out))
                .collect::<Vec<_>>();
            rows.sort_unstable();
            let mut writes = self.0.lock().unwrap();
            writes.push((batch.token, rows));
            if writes.len() == 1 {
                bail!("Lost acknowledgement");
            }
            Ok(())
        }
    }
    let sink = Sink::default();
    let meter = ResourceMeter::default();
    let unit_io_uuid = Uuid::new_v4();
    let old = Uuid::from_u128(1);
    let new = Uuid::from_u128(2);
    let incr = |user_uuid| ResourceIncrement {
        unit_io_uuid,
        user_uuid,
        messages: MessageCounts {
            external_out: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    meter.record(incr(old));
    meter.record(incr(new));
    meter.record(incr(old));
    assert!(meter.flush(&sink).await.is_err());
    meter.record(incr(new));
    meter.flush(&sink).await?;
    meter.flush(&sink).await?;
    let writes = sink.0.lock().unwrap();
    assert_eq!(writes.len(), 3);
    assert_eq!(writes[0], writes[1]);
    assert_eq!(writes[0].1, [(old, 2), (new, 1)]);
    assert_ne!(writes[0].0, writes[2].0);
    assert_eq!(writes[2].1, [(new, 1)]);
    Ok(())
}

unit_cases! {
    async billing_flush_retries_same_token_without_merging_distinct_payers,
    async retries_the_same_batch_with_a_bounded_queue_and_drains_on_close,
    async writes_other_policies_while_one_commit_waits_and_only_retries_failed_rows,
    async clearing_logs_discards_buffered_and_delayed_samples_only_for_that_output,
    sync resource_batches_count_distinct_unit_io_hours,
}
