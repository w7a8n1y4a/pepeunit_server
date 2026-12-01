use std::collections::{BTreeMap, HashMap, btree_map::Entry};
use std::future::Future;

use anyhow::Result;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{
    process_message::TelemetryWrite,
    resources::{RecordTraffic, ResourceIncrement},
};
use crate::entities::telemetry::data_pipe::{
    Aggregate, AggregatedPoint, Alert, Sample, StatePoint,
};

pub struct LastValue {
    pub value: String,
    pub at: DateTime<Utc>,
}

pub struct Record {
    pub unit_io_uuid: Uuid,
    pub point: StatePoint,
    pub max_count: u32,
}

pub struct WindowRecord {
    pub unit_io_uuid: Uuid,
    pub point: StatePoint,
    pub expires_at: DateTime<Utc>,
}

pub struct AggregationRecord {
    pub unit_io_uuid: Uuid,
    pub point: AggregatedPoint,
}

pub trait TelemetryStorage: Send + Sync {
    fn last_values(
        &self,
        values: &HashMap<Uuid, LastValue>,
    ) -> impl Future<Output = Result<()>> + Send;
    fn records(&self, records: &[Record]) -> impl Future<Output = Result<()>> + Send;
    fn window(&self, records: &[WindowRecord]) -> impl Future<Output = Result<()>> + Send;
    fn aggregation(&self, records: &[AggregationRecord])
    -> impl Future<Output = Result<()>> + Send;
    fn alerts(&self, alerts: &[Alert]) -> impl Future<Output = Result<()>> + Send;
}

pub struct FlushTelemetry<S, M> {
    storage: S,
    traffic: M,
    pub buffers: Buffers,
    committed: ClickHouseWrites,
}

#[derive(Default)]
struct ClickHouseWrites {
    n_last_entry: usize,
    window_entry: usize,
    aggregation_entry: usize,
    batches: usize,
}

#[derive(Default)]
pub struct Buffers {
    values: HashMap<Uuid, LastValue>,
    records: Vec<Record>,
    window: Vec<WindowRecord>,
    aggregates: BTreeMap<(DateTime<Utc>, Uuid), Aggregate>,
    alerts: Vec<Alert>,
}

impl Buffers {
    pub fn add(&mut self, effect: TelemetryWrite) {
        match effect {
            TelemetryWrite::Alert(alert) => self.alerts.push(alert),
            TelemetryWrite::Sample(unit_io_uuid, sample) => match sample {
                Sample::LastValue { value, at } => {
                    self.values.insert(unit_io_uuid, LastValue { value, at });
                }
                Sample::Records { point, max_count } => self.records.push(Record {
                    unit_io_uuid,
                    point,
                    max_count,
                }),
                Sample::Window { point, expires_at } => self.window.push(WindowRecord {
                    unit_io_uuid,
                    point,
                    expires_at,
                }),
                Sample::Aggregate(observation) => match self
                    .aggregates
                    .entry((observation.start, unit_io_uuid))
                {
                    Entry::Occupied(mut aggregate) => aggregate.get_mut().add(observation.value),
                    Entry::Vacant(aggregate) => {
                        aggregate.insert(Aggregate::new(observation));
                    }
                },
            },
        }
    }

    fn ready_aggregates(&mut self, at: DateTime<Utc>) -> Vec<AggregationRecord> {
        let expired: Vec<_> = self
            .aggregates
            .iter()
            .filter_map(|(key, aggregate)| aggregate.ended(at).then_some(*key))
            .collect();
        expired
            .into_iter()
            .filter_map(|key| {
                self.aggregates
                    .remove(&key)
                    .map(|aggregate| AggregationRecord {
                        unit_io_uuid: key.1,
                        point: aggregate.finish(at),
                    })
            })
            .collect()
    }
}

impl<S: TelemetryStorage, M: RecordTraffic> FlushTelemetry<S, M> {
    const AGGREGATION_RECORD_BYTES: u64 = 53;

    pub fn new(storage: S, traffic: M) -> Self {
        Self {
            storage,
            traffic,
            buffers: Buffers::default(),
            committed: ClickHouseWrites::default(),
        }
    }

    pub async fn execute(&mut self, limit: usize) {
        let buffers = &mut self.buffers;

        if buffers.values.len() >= limit {
            match self.storage.last_values(&buffers.values).await {
                Ok(()) => {
                    tracing::debug!(
                        buffer = "LastValue",
                        rows = buffers.values.len(),
                        "Flushed DataPipe buffer"
                    );
                    buffers.values.clear();
                }
                Err(error) => tracing::error!(%error, "Cannot store DataPipe LastValue records"),
            }
        }

        if buffers.records.len() >= limit {
            let records = &mut buffers.records;
            match self.storage.records(records).await {
                Ok(()) => {
                    self.committed.n_last_entry += records.len();
                    self.committed.batches += 1;
                    Self::record_writes(
                        &self.traffic,
                        records.iter().map(|record| record.unit_io_uuid),
                        ResourceIncrement::DATA_PIPE_SAMPLE_BYTES,
                    );
                    tracing::debug!(
                        buffer = "NRecords",
                        rows = records.len(),
                        "Flushed DataPipe buffer"
                    );
                }
                Err(error) => {
                    tracing::error!(%error, rows = records.len(), "Cannot store DataPipe NRecords records")
                }
            }
            records.clear();
        }

        if buffers.window.len() >= limit {
            let records = &mut buffers.window;
            match self.storage.window(records).await {
                Ok(()) => {
                    self.committed.window_entry += records.len();
                    self.committed.batches += 1;
                    Self::record_writes(
                        &self.traffic,
                        records.iter().map(|record| record.unit_io_uuid),
                        ResourceIncrement::DATA_PIPE_SAMPLE_BYTES,
                    );
                    tracing::debug!(
                        buffer = "TimeWindow",
                        rows = records.len(),
                        "Flushed DataPipe buffer"
                    );
                }
                Err(error) => {
                    tracing::error!(%error, rows = records.len(), "Cannot store DataPipe TimeWindow records")
                }
            }
            records.clear();
        }

        if buffers.alerts.len() >= limit {
            match self.storage.alerts(&buffers.alerts).await {
                Ok(()) => {
                    tracing::debug!(
                        buffer = "Alerts",
                        rows = buffers.alerts.len(),
                        "Flushed DataPipe buffer"
                    );
                    buffers.alerts.clear();
                }
                Err(error) => tracing::error!(%error, "Cannot store DataPipe alerts"),
            }
        }
    }

    pub async fn flush_periodic(&mut self) {
        let aggregation = self.buffers.ready_aggregates(Utc::now());
        if !aggregation.is_empty() {
            match self.storage.aggregation(&aggregation).await {
                Ok(()) => {
                    self.committed.aggregation_entry += aggregation.len();
                    self.committed.batches += 1;
                    Self::record_writes(
                        &self.traffic,
                        aggregation.iter().map(|record| record.unit_io_uuid),
                        Self::AGGREGATION_RECORD_BYTES,
                    );
                    tracing::debug!(
                        buffer = "Aggregation",
                        rows = aggregation.len(),
                        "Flushed DataPipe buffer"
                    );
                }
                Err(error) => {
                    tracing::error!(%error, rows = aggregation.len(), "Cannot store DataPipe aggregation")
                }
            }
        }
        self.execute(1).await;
        let committed = std::mem::take(&mut self.committed);
        if committed.batches != 0 {
            tracing::info!(
                batches = committed.batches,
                n_last_entry = (committed.n_last_entry != 0).then_some(committed.n_last_entry),
                window_entry = (committed.window_entry != 0).then_some(committed.window_entry),
                aggregation_entry =
                    (committed.aggregation_entry != 0).then_some(committed.aggregation_entry),
                "Stored DataPipe rows in ClickHouse"
            );
        }
    }

    fn record_writes(traffic: &M, unit_io_ids: impl IntoIterator<Item = Uuid>, row_size: u64) {
        let mut totals = HashMap::<_, u64>::new();
        let at = Utc::now();
        for id in unit_io_ids {
            *totals.entry(id).or_default() += row_size;
        }
        for (unit_io_uuid, total) in totals {
            traffic.record(ResourceIncrement {
                unit_io_uuid,
                at,
                requests: 0,
                bytes: 0,
                data_pipe_bytes: total,
            });
        }
    }
}
