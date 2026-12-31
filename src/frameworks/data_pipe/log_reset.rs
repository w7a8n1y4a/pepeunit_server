use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use futures_util::future::BoxFuture;
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use crate::entities::telemetry::data_pipe::Sample;
use crate::interface_adapters::outbound::{clickhouse::ClickHouseStore, postgres::PostgresStore};
use crate::use_cases::{
    devices::messages::ClearDeviceLogs,
    telemetry::{buffers::PendingTelemetry, process_message::TelemetryWrite},
};

#[derive(Clone, Default)]
pub(crate) struct LogHistoryWriter(Arc<Mutex<Option<mpsc::Sender<WriteRequest>>>>);

pub(crate) struct DeviceLogHistory {
    pub postgres: PostgresStore,
    pub clickhouse: ClickHouseStore,
    pub writer: LogHistoryWriter,
}

pub(crate) enum WriteRequest {
    Persist(TelemetryWrite),
    ClearLogs(LogResetRequest),
    Flush(oneshot::Sender<()>),
}

type ClearHistory = Box<dyn FnOnce() -> BoxFuture<'static, Result<()>> + Send + Sync>;

pub(crate) struct LogResetRequest {
    pub uuid: Uuid,
    pub clear: ClearHistory,
    pub completed: oneshot::Sender<Result<()>>,
}

impl LogHistoryWriter {
    pub(super) fn set_writer(&self, writer: Option<mpsc::Sender<WriteRequest>>) {
        *self.0.lock().unwrap() = writer;
    }

    async fn clear(&self, uuid: Uuid, clear: ClearHistory) -> Result<()> {
        let writer = self
            .0
            .lock()
            .unwrap()
            .clone()
            .context("DataPipe writer is not running")?;
        let (completed, result) = oneshot::channel();
        writer
            .send(WriteRequest::ClearLogs(LogResetRequest {
                uuid,
                clear,
                completed,
            }))
            .await
            .context("DataPipe writer stopped before clearing log history")?;
        result
            .await
            .context("DataPipe writer stopped while clearing log history")?
    }
}

impl ClearDeviceLogs for DeviceLogHistory {
    fn clear(&self, unit: Uuid) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let Some(uuid) = self.postgres.log_output_uuid(unit).await? else {
                return Ok(());
            };
            let postgres = self.postgres.clone();
            let clickhouse = self.clickhouse.clone();
            self.writer
                .clear(
                    uuid,
                    Box::new(move || {
                        Box::pin(async move {
                            clickhouse.clear_log_samples(uuid).await?;
                            postgres.clear_log_state(uuid).await
                        })
                    }),
                )
                .await
        })
    }
}

#[derive(Default)]
pub(super) struct LogCutoffs(HashMap<Uuid, DateTime<Utc>>);

impl LogCutoffs {
    pub fn accepts(&self, write: &TelemetryWrite) -> bool {
        let TelemetryWrite::Sample(uuid, _, sample) = write else {
            return true;
        };
        let Some(cutoff) = self.0.get(uuid) else {
            return true;
        };
        let received_at = match sample {
            Sample::LastValue { at, .. } => at,
            Sample::Records { point, .. } | Sample::Window { point, .. } => &point.at,
            Sample::Aggregate(observation) => &observation.end,
        };
        received_at > cutoff
    }

    pub async fn clear(&mut self, request: LogResetRequest, pending: &mut PendingTelemetry) {
        if request.completed.is_closed() {
            return;
        }
        let result = (request.clear)().await;
        if result.is_ok() {
            pending.discard_samples(request.uuid);
            self.0.insert(request.uuid, Utc::now());
        }
        let _ = request.completed.send(result);
    }
}

impl crate::use_cases::telemetry::resources::FlushDataPipe for LogHistoryWriter {
    fn flush(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let writer = self
                .0
                .lock()
                .unwrap()
                .clone()
                .context("DataPipe writer is not running")?;
            let (completed, result) = oneshot::channel();
            writer
                .send(WriteRequest::Flush(completed))
                .await
                .context("DataPipe writer stopped before flush")?;
            result
                .await
                .context("DataPipe writer stopped while flushing")
        })
    }
}
