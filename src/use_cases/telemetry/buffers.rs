use std::collections::{BTreeMap, HashMap, btree_map::Entry};
use std::future::Future;

use anyhow::{Context, Result};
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
    fn records(&self, token: Uuid, records: &[Record]) -> impl Future<Output = Result<()>> + Send;
    fn window(
        &self,
        token: Uuid,
        records: &[WindowRecord],
    ) -> impl Future<Output = Result<()>> + Send;
    fn aggregation(
        &self,
        token: Uuid,
        records: &[AggregationRecord],
    ) -> impl Future<Output = Result<()>> + Send;
    fn alerts(&self, alerts: &[Alert]) -> impl Future<Output = Result<()>> + Send;
}

pub struct FlushTelemetry<S, M> {
    storage: S,
    traffic: M,
    pub buffers: Buffers,
    aggregation: PendingBatch<AggregationRecord>,
    committed: ClickHouseWrites,
}

struct PendingBatch<T> {
    rows: Vec<T>,
    token: Option<Uuid>,
}

impl<T> Default for PendingBatch<T> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            token: None,
        }
    }
}

impl<T> PendingBatch<T> {
    fn token(&mut self) -> Uuid {
        *self.token.get_or_insert_with(Uuid::new_v4)
    }

    fn clear(&mut self) {
        self.rows.clear();
        self.token = None;
    }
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
    records: PendingBatch<Record>,
    window: PendingBatch<WindowRecord>,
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
                Sample::Records { point, max_count } => self.records.rows.push(Record {
                    unit_io_uuid,
                    point,
                    max_count,
                }),
                Sample::Window { point, expires_at } => self.window.rows.push(WindowRecord {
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
            aggregation: PendingBatch::default(),
            committed: ClickHouseWrites::default(),
        }
    }

    pub async fn execute(&mut self, limit: usize) -> Result<()> {
        let buffers = &mut self.buffers;

        if buffers.values.len() >= limit {
            self.storage
                .last_values(&buffers.values)
                .await
                .context("Store DataPipe LastValue records")?;
            tracing::debug!(
                buffer = "LastValue",
                rows = buffers.values.len(),
                "Flushed DataPipe buffer"
            );
            buffers.values.clear();
        }

        if buffers.records.rows.len() >= limit {
            let batch = &mut buffers.records;
            let token = batch.token();
            self.storage
                .records(token, &batch.rows)
                .await
                .context("Store DataPipe NRecords records")?;
            let rows = batch.rows.len();
            self.committed.n_last_entry += rows;
            self.committed.batches += 1;
            Self::record_writes(
                &self.traffic,
                batch.rows.iter().map(|record| record.unit_io_uuid),
                ResourceIncrement::DATA_PIPE_SAMPLE_BYTES,
            );
            tracing::debug!(buffer = "NRecords", rows, "Flushed DataPipe buffer");
            batch.clear();
        }

        if buffers.window.rows.len() >= limit {
            let batch = &mut buffers.window;
            let token = batch.token();
            self.storage
                .window(token, &batch.rows)
                .await
                .context("Store DataPipe TimeWindow records")?;
            let rows = batch.rows.len();
            self.committed.window_entry += rows;
            self.committed.batches += 1;
            Self::record_writes(
                &self.traffic,
                batch.rows.iter().map(|record| record.unit_io_uuid),
                ResourceIncrement::DATA_PIPE_SAMPLE_BYTES,
            );
            tracing::debug!(buffer = "TimeWindow", rows, "Flushed DataPipe buffer");
            batch.clear();
        }

        if buffers.alerts.len() >= limit {
            self.storage
                .alerts(&buffers.alerts)
                .await
                .context("Store DataPipe alerts")?;
            tracing::debug!(
                buffer = "Alerts",
                rows = buffers.alerts.len(),
                "Flushed DataPipe buffer"
            );
            buffers.alerts.clear();
        }
        Ok(())
    }

    pub async fn flush_periodic(&mut self) -> Result<()> {
        let batch = &mut self.aggregation;
        if batch.rows.is_empty() {
            batch.rows = self.buffers.ready_aggregates(Utc::now());
        }
        if !batch.rows.is_empty() {
            let token = batch.token();
            self.storage
                .aggregation(token, &batch.rows)
                .await
                .context("Store DataPipe aggregation")?;
            let rows = batch.rows.len();
            self.committed.aggregation_entry += rows;
            self.committed.batches += 1;
            Self::record_writes(
                &self.traffic,
                batch.rows.iter().map(|record| record.unit_io_uuid),
                Self::AGGREGATION_RECORD_BYTES,
            );
            tracing::debug!(buffer = "Aggregation", rows, "Flushed DataPipe buffer");
            batch.clear();
        }
        self.execute(1).await?;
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
        Ok(())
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
