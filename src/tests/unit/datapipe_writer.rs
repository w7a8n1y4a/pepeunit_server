use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use bytes::Bytes;
use chrono::{DateTime, TimeDelta, Utc};
use tokio::{
    sync::{Notify, mpsc},
    time::timeout,
};
use uuid::Uuid;

use crate::entities::telemetry::data_pipe::{Alert, Sample, StatePoint, ValueType};
use crate::frameworks::data_pipe::{DataPipe, TelemetryRequest};
use crate::interface_adapters::outbound::telemetry_spool::TelemetrySpool;
use crate::use_cases::telemetry::{
    buffers::{AggregationRecord, LastValue, Record, TelemetryStorage, WindowRecord},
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
    pause_first: bool,
}

impl TelemetryStorage for Arc<InterruptedWindowStorage> {
    async fn last_values(&self, _: &HashMap<Uuid, LastValue>) -> Result<()> {
        bail!("Unexpected LastValue write")
    }

    async fn records(&self, _: Uuid, _: &[Record]) -> Result<()> {
        bail!("Unexpected NRecords write")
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
            if self.pause_first {
                std::future::pending::<()>().await;
            }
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

async fn retries_the_same_batch_and_drains_accepted_samples_in_order_on_close() -> Result<()> {
    let storage = Arc::new(InterruptedWindowStorage::default());
    let traffic = StoredBytes::default();
    let directory = tempfile::tempdir()?;
    let spool = TelemetrySpool::open(directory.path().to_path_buf(), "test".into()).await?;
    let (tx, rx) = mpsc::channel(2);
    let writer = tokio::spawn(DataPipe::write_effects(
        rx,
        spool,
        storage.clone(),
        traffic.clone(),
        2,
        Duration::from_secs(60),
    ));
    let io = Uuid::new_v4();
    let at = Utc::now();
    let (first, first_accepted) = window_request(io, at, b"1");
    let (second, second_accepted) = window_request(io, at, b"2");
    tx.send(first).await?;
    tx.send(second).await?;
    first_accepted.await?;
    second_accepted.await?;
    timeout(Duration::from_secs(3), storage.interrupted.notified()).await?;
    assert_eq!(traffic.0.load(Ordering::Relaxed), 0);

    let (third, third_accepted) = window_request(io, at, b"3");
    tx.send(third).await?;
    drop(tx);
    timeout(Duration::from_secs(5), writer).await???;
    third_accepted.await?;

    let attempts = storage.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0], attempts[1]);
    assert_eq!(
        attempts[1].values,
        [Bytes::from_static(b"1"), Bytes::from_static(b"2")]
    );
    assert_eq!(attempts[2].values, [Bytes::from_static(b"3")]);
    assert_ne!(attempts[1].token, attempts[2].token);
    assert_eq!(
        traffic.0.load(Ordering::Relaxed),
        3 * ResourceIncrement::DATA_PIPE_SAMPLE_BYTES
    );
    Ok(())
}

async fn replays_accepted_samples_with_the_same_token_after_the_writer_stops() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let spool = TelemetrySpool::open(directory.path().to_path_buf(), "replay".into()).await?;
    let storage = Arc::new(InterruptedWindowStorage {
        pause_first: true,
        ..Default::default()
    });
    let traffic = StoredBytes::default();
    let (tx, rx) = mpsc::channel(2);
    let writer = tokio::spawn(DataPipe::write_effects(
        rx,
        spool,
        storage.clone(),
        traffic.clone(),
        2,
        Duration::from_secs(60),
    ));
    let io = Uuid::new_v4();
    let at = Utc::now();
    let (first, first_accepted) = window_request(io, at, b"1");
    let (second, second_accepted) = window_request(io, at, b"2");
    tx.send(first).await?;
    tx.send(second).await?;
    first_accepted.await?;
    second_accepted.await?;
    timeout(Duration::from_secs(3), storage.interrupted.notified()).await?;
    let (third, third_accepted) = window_request(io, at, b"3");
    tx.send(third).await?;
    timeout(Duration::from_secs(3), third_accepted).await??;
    writer.abort();
    assert!(writer.await.expect_err("Writer stopped").is_cancelled());
    drop(tx);

    let spool = TelemetrySpool::open(directory.path().to_path_buf(), "replay".into()).await?;
    let (tx, rx) = mpsc::channel(2);
    let (fourth, fourth_accepted) = window_request(io, at, b"4");
    tx.send(fourth).await?;
    drop(tx);
    timeout(
        Duration::from_secs(3),
        DataPipe::write_effects(
            rx,
            spool,
            storage.clone(),
            traffic.clone(),
            2,
            Duration::from_secs(60),
        ),
    )
    .await??;
    fourth_accepted.await?;
    let attempts = storage.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0], attempts[1]);
    assert_eq!(
        attempts[1].values,
        [Bytes::from_static(b"1"), Bytes::from_static(b"2")]
    );
    assert_eq!(
        attempts[2].values,
        [Bytes::from_static(b"3"), Bytes::from_static(b"4")]
    );
    assert_ne!(attempts[1].token, attempts[2].token);
    Ok(())
}

fn window_request(
    io: Uuid,
    at: DateTime<Utc>,
    value: &'static [u8],
) -> (TelemetryRequest, tokio::sync::oneshot::Receiver<()>) {
    TelemetryRequest::new(TelemetryWrite::Sample(
        io,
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

unit_cases! {
    async retries_the_same_batch_and_drains_accepted_samples_in_order_on_close,
    async replays_accepted_samples_with_the_same_token_after_the_writer_stops,
    sync resource_batches_count_distinct_unit_io_hours,
}
