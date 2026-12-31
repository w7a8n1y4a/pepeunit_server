use std::collections::HashMap;
use std::future::Future;
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicI64, Ordering},
};
use std::time::Duration;

use anyhow::{Context, Result};
use arc_swap::ArcSwapOption;
use chrono::{DateTime, Utc};
use futures_util::future::BoxFuture;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use uuid::Uuid;

use super::configuration::Probe;
use crate::entities::identity::Agent;
use crate::entities::instances::monitoring::InstanceResourceSample;
use crate::use_cases::devices::unit_io::{ReadUnitIo, UnitIoStore};
use crate::use_cases::errors::ApplicationError;

pub struct ResourceHistory {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub requests: u64,
    pub bytes: u64,
    pub data_pipe_bytes: u64,
}

pub struct UnitIoTraffic {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub requests_per_second: f64,
    pub bytes_per_second: f64,
    pub data_pipe_bytes: u64,
}

pub trait TrafficHistory: Send + Sync {
    fn list(
        &self,
        uuid: Uuid,
        at: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<ResourceHistory>>> + Send;
}

pub struct ReadUnitIoTraffic<P, H> {
    pub unit_io: ReadUnitIo<P>,
    pub history: H,
}

impl<P: UnitIoStore, H: TrafficHistory> ReadUnitIoTraffic<P, H> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<Vec<UnitIoTraffic>, ApplicationError> {
        let unit_io = self.unit_io.execute(agent, uuid).await?;
        let now = Utc::now();
        let samples = self.history.list(unit_io.uuid, now).await?;
        Ok(samples
            .into_iter()
            .map(|row| UnitIoTraffic::from_window(row, now))
            .collect())
    }
}

impl UnitIoTraffic {
    fn from_window(row: ResourceHistory, now: DateTime<Utc>) -> Self {
        let elapsed = (now.min(row.end) - row.start).as_seconds_f64();
        let per_second = |total: u64| {
            if elapsed > 0.0 {
                total as f64 / elapsed
            } else {
                0.0
            }
        };
        Self {
            start: row.start,
            end: row.end,
            requests_per_second: per_second(row.requests),
            bytes_per_second: per_second(row.bytes),
            data_pipe_bytes: row.data_pipe_bytes,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MessageCounts {
    pub local_in: u64,
    pub local_out: u64,
    pub external_in: u64,
    pub external_out: u64,
}

#[derive(Debug, Default)]
pub struct ResourceIncrement {
    pub written_samples: u64,
    pub user_uuid: Uuid,
    pub messages: MessageCounts,
    pub unit_io_uuid: Uuid,
    pub at: DateTime<Utc>,
    pub requests: u64,
    pub bytes: u64,
    pub data_pipe_bytes: u64,
}

impl ResourceIncrement {
    pub(crate) const DATA_PIPE_SAMPLE_BYTES: u64 = 34;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ResourceWindow {
    pub user_uuid: Uuid,
    pub messages: MessageCounts,
    pub unit_io_uuid: Uuid,
    pub start: DateTime<Utc>,
    pub requests: u64,
    pub bytes: u64,
    pub data_pipe_bytes: u64,
}

pub trait RecordTraffic: Send + Sync {
    fn record(&self, increment: ResourceIncrement);
}

pub struct ResourceBatch {
    pub token: Uuid,
    pub windows: Vec<ResourceWindow>,
}

#[derive(Default)]
pub struct ResourceWindows {
    windows: HashMap<(Uuid, Uuid, DateTime<Utc>), ResourceWindow>,
}

impl ResourceWindows {
    const SECONDS_PER_HOUR: i64 = 3600;

    pub fn add(&mut self, increment: ResourceIncrement) {
        let at = increment.at.timestamp();
        let start = DateTime::from_timestamp(at - at.rem_euclid(Self::SECONDS_PER_HOUR), 0)
            .unwrap_or(increment.at);
        let key = (increment.unit_io_uuid, increment.user_uuid, start);
        let window = self.windows.entry(key).or_insert(ResourceWindow {
            unit_io_uuid: increment.unit_io_uuid,
            start,
            user_uuid: increment.user_uuid,
            ..Default::default()
        });
        window.messages.local_in += increment.messages.local_in;
        window.messages.local_out += increment.messages.local_out;
        window.messages.external_in += increment.messages.external_in;
        window.messages.external_out += increment.messages.external_out;
        window.requests += increment.requests;
        window.bytes += increment.bytes;
        window.data_pipe_bytes += increment.data_pipe_bytes;
    }

    pub fn ready(&self, limit: usize) -> bool {
        self.windows.len() >= limit
    }

    pub fn take(&mut self) -> Option<ResourceBatch> {
        if self.windows.is_empty() {
            return None;
        }
        let windows = self.windows.drain().map(|(_, window)| window).collect();
        Some(ResourceBatch {
            token: Uuid::new_v4(),
            windows,
        })
    }
}

pub trait FlushDataPipe: Send + Sync {
    fn flush(&self) -> BoxFuture<'_, Result<()>>;
}

pub trait WriteTraffic: Send + Sync {
    fn write_traffic(&self, batch: &ResourceBatch) -> impl Future<Output = Result<()>> + Send;
}

#[derive(Default, Clone)]
pub struct ResourceMeter(Arc<MeterState>);

#[derive(Default)]
struct MeterState {
    pending: Mutex<ResourceWindows>,
    in_flight: AsyncMutex<Option<ResourceBatch>>,
    ready: Notify,
    writer: Mutex<Option<Arc<dyn FlushDataPipe>>>,
    probe_user: OnceLock<Uuid>,
    probe: ArcSwapOption<Probe>,
    last_calibration: AtomicI64,
}

impl ResourceMeter {
    const EAGER_FLUSH_WINDOWS: usize = 16_384;
    const FLUSH_TIMEOUT: Duration = Duration::from_secs(30);

    pub(crate) fn probe_user(&self) -> Uuid {
        *self.0.probe_user.get_or_init(Uuid::new_v4)
    }

    pub(crate) fn set_probe(&self, probe: Option<Arc<Probe>>) {
        if probe.is_none() {
            self.0
                .last_calibration
                .store(Utc::now().timestamp(), Ordering::Relaxed);
        }
        self.0.probe.store(probe);
    }

    pub(crate) fn recently_calibrated(&self) -> bool {
        Utc::now().timestamp() - self.0.last_calibration.load(Ordering::Relaxed)
            < InstanceResourceSample::INTERVAL_SECONDS
    }

    pub(crate) fn probe(&self, uuid: Uuid) -> Option<Arc<Probe>> {
        self.0
            .probe
            .load_full()
            .filter(|probe| probe.snapshot.nodes.contains_key(&uuid))
    }

    pub(crate) fn set_writer(&self, writer: Option<Arc<dyn FlushDataPipe>>) {
        *self.0.writer.lock().unwrap() = writer;
    }

    pub(crate) async fn flush_data_pipe(&self) -> Result<()> {
        let writer = self.0.writer.lock().unwrap().clone();
        if let Some(writer) = writer {
            tokio::time::timeout(Self::FLUSH_TIMEOUT, writer.flush())
                .await
                .context("Timed out flushing DataPipe before metering")??;
        }
        Ok(())
    }

    pub(crate) async fn ready(&self) {
        self.0.ready.notified().await;
    }

    pub(crate) async fn flush<H: WriteTraffic>(&self, storage: &H) -> Result<()> {
        let mut guard = self.0.in_flight.lock().await;
        if let Some(batch) = guard.as_ref() {
            storage.write_traffic(batch).await?;
        }
        *guard = self
            .0
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        if let Some(batch) = guard.as_ref() {
            storage.write_traffic(batch).await?;
            *guard = None;
        }
        Ok(())
    }
}

impl RecordTraffic for ResourceMeter {
    fn record(&self, increment: ResourceIncrement) {
        if self.0.probe_user.get() == Some(&increment.user_uuid) {
            if let Some(probe) = self.probe(increment.unit_io_uuid) {
                probe.observe(increment.messages, increment.written_samples);
            }
            return;
        }
        let mut pending = self
            .0
            .pending
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let previously_ready = pending.ready(Self::EAGER_FLUSH_WINDOWS);
        pending.add(increment);
        let notify = !previously_ready && pending.ready(Self::EAGER_FLUSH_WINDOWS);
        drop(pending);
        if notify {
            self.0.ready.notify_one();
        }
    }
}
