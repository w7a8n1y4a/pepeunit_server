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
    pub user_uuid: Uuid,
    pub point: StatePoint,
    pub max_count: u32,
}

pub struct WindowRecord {
    pub unit_io_uuid: Uuid,
    pub user_uuid: Uuid,
    pub point: StatePoint,
    pub expires_at: DateTime<Utc>,
}

pub struct AggregationRecord {
    pub unit_io_uuid: Uuid,
    pub user_uuid: Uuid,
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
    pub pending: PendingTelemetry,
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

#[derive(Clone, Copy)]
pub enum FlushMode {
    Batch(usize),
    Periodic,
}

impl FlushMode {
    fn limit(self) -> usize {
        match self {
            Self::Batch(limit) => limit,
            Self::Periodic => 1,
        }
    }
}

#[derive(Default)]
pub struct PendingTelemetry {
    values: HashMap<Uuid, LastValue>,
    records: PendingBatch<Record>,
    window: PendingBatch<WindowRecord>,
    aggregates: BTreeMap<(DateTime<Utc>, Uuid, Uuid), Aggregate>,
    aggregation: PendingBatch<AggregationRecord>,
    alerts: Vec<Alert>,
    mode: Option<FlushMode>,
}

impl PendingTelemetry {
    pub fn discard_samples(&mut self, uuid: Uuid) {
        self.values.remove(&uuid);
        self.records.rows.retain(|row| row.unit_io_uuid != uuid);
        self.window.rows.retain(|row| row.unit_io_uuid != uuid);
        self.aggregates.retain(|(_, io, _), _| *io != uuid);
        self.aggregation.rows.retain(|row| row.unit_io_uuid != uuid);
    }

    pub fn add(&mut self, effect: TelemetryWrite) {
        match effect {
            TelemetryWrite::Alert(alert) => self.alerts.push(alert),
            TelemetryWrite::Sample(unit_io_uuid, user_uuid, sample) => match sample {
                Sample::LastValue { value, at } => {
                    self.values.insert(unit_io_uuid, LastValue { value, at });
                }
                Sample::Records { point, max_count } => self.records.rows.push(Record {
                    unit_io_uuid,
                    user_uuid,
                    point,
                    max_count,
                }),
                Sample::Window { point, expires_at } => self.window.rows.push(WindowRecord {
                    unit_io_uuid,
                    user_uuid,
                    point,
                    expires_at,
                }),
                Sample::Aggregate(observation) => {
                    match self
                        .aggregates
                        .entry((observation.start, unit_io_uuid, user_uuid))
                    {
                        Entry::Occupied(mut aggregate) => {
                            aggregate.get_mut().add(observation.value)
                        }
                        Entry::Vacant(aggregate) => {
                            aggregate.insert(Aggregate::new(observation));
                        }
                    }
                }
            },
        }
    }

    pub fn prepare(&mut self, mode: FlushMode) -> bool {
        if self.mode.is_some() {
            return false;
        }
        if matches!(mode, FlushMode::Periodic) {
            self.aggregation.rows = self.ready_aggregates(Utc::now());
        }
        let limit = mode.limit();
        let mut ready = self.values.len() >= limit || self.alerts.len() >= limit;
        if self.records.rows.len() >= limit {
            self.records.token();
            ready = true;
        }
        if self.window.rows.len() >= limit {
            self.window.token();
            ready = true;
        }
        if !self.aggregation.rows.is_empty() {
            self.aggregation.token();
            ready = true;
        }
        self.mode = ready.then_some(mode);
        ready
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
                        user_uuid: key.2,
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
            pending: PendingTelemetry::default(),
            committed: ClickHouseWrites::default(),
        }
    }

    pub async fn execute(&mut self) -> Result<()> {
        let Some(mode) = self.pending.mode else {
            return Ok(());
        };
        let buffers = &mut self.pending;
        let limit = mode.limit();
        let storage = &self.storage;
        let traffic = &self.traffic;

        let (aggregation, values, records, window) = tokio::join!(
            async {
                let batch = &mut buffers.aggregation;
                let Some(token) = batch.token else {
                    return Ok::<_, anyhow::Error>(0);
                };
                storage
                    .aggregation(token, &batch.rows)
                    .await
                    .context("Store DataPipe aggregation")?;
                Ok(Self::commit_batch(
                    batch,
                    traffic,
                    Self::AGGREGATION_RECORD_BYTES,
                    "Aggregation",
                    |row| (row.unit_io_uuid, row.user_uuid),
                ))
            },
            async {
                let values = &mut buffers.values;
                if values.len() >= limit {
                    storage
                        .last_values(values)
                        .await
                        .context("Store DataPipe LastValue records")?;
                    tracing::debug!(
                        buffer = "LastValue",
                        rows = values.len(),
                        "Flushed DataPipe buffer"
                    );
                    values.clear();
                }
                Ok::<_, anyhow::Error>(())
            },
            async {
                let batch = &mut buffers.records;
                let Some(token) = batch.token else {
                    return Ok::<_, anyhow::Error>(0);
                };
                storage
                    .records(token, &batch.rows)
                    .await
                    .context("Store DataPipe NRecords records")?;
                Ok(Self::commit_batch(
                    batch,
                    traffic,
                    ResourceIncrement::DATA_PIPE_SAMPLE_BYTES,
                    "NRecords",
                    |row| (row.unit_io_uuid, row.user_uuid),
                ))
            },
            async {
                let batch = &mut buffers.window;
                let Some(token) = batch.token else {
                    return Ok::<_, anyhow::Error>(0);
                };
                storage
                    .window(token, &batch.rows)
                    .await
                    .context("Store DataPipe TimeWindow records")?;
                Ok(Self::commit_batch(
                    batch,
                    traffic,
                    ResourceIncrement::DATA_PIPE_SAMPLE_BYTES,
                    "TimeWindow",
                    |row| (row.unit_io_uuid, row.user_uuid),
                ))
            },
        );
        for (result, count) in [
            (&aggregation, &mut self.committed.aggregation_entry),
            (&records, &mut self.committed.n_last_entry),
            (&window, &mut self.committed.window_entry),
        ] {
            if let Ok(rows) = result {
                *count += rows;
                self.committed.batches += usize::from(*rows != 0);
            }
        }
        aggregation?;
        values?;
        records?;
        window?;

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
        self.pending.mode = None;
        if matches!(mode, FlushMode::Periodic) {
            self.report();
        }
        Ok(())
    }

    fn commit_batch<T>(
        batch: &mut PendingBatch<T>,
        traffic: &M,
        row_size: u64,
        buffer: &str,
        payer: impl Fn(&T) -> (Uuid, Uuid),
    ) -> usize {
        let rows = batch.rows.len();
        Self::record_writes(traffic, batch.rows.iter().map(payer), row_size);
        tracing::debug!(buffer, rows, "Flushed DataPipe buffer");
        batch.clear();
        rows
    }

    fn report(&mut self) {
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

    fn record_writes(
        traffic: &M,
        unit_io_ids: impl IntoIterator<Item = (Uuid, Uuid)>,
        row_size: u64,
    ) {
        let mut totals = HashMap::<_, u64>::new();
        let at = Utc::now();
        for id in unit_io_ids {
            *totals.entry(id).or_default() += 1;
        }
        for ((unit_io_uuid, user_uuid), total) in totals {
            traffic.record(ResourceIncrement {
                unit_io_uuid,
                user_uuid,
                at,
                requests: 0,
                bytes: 0,
                data_pipe_bytes: total * row_size,
                written_samples: total,
                ..Default::default()
            });
        }
    }
}
