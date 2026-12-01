use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::frameworks::lifecycle;
use crate::interface_adapters::outbound::clickhouse::ClickHouseStore;
use crate::use_cases::telemetry::resources::{
    RecordTraffic, ResourceBatch, ResourceIncrement, ResourceWindows,
};

#[derive(Clone)]
pub struct ResourceMeter(Arc<MeterState>);

struct MeterState {
    limit: usize,
    pending: Mutex<ResourceWindows>,
    ready: Notify,
}

impl ResourceMeter {
    pub fn new(limit: usize) -> Self {
        Self(Arc::new(MeterState {
            limit,
            pending: Mutex::new(ResourceWindows::default()),
            ready: Notify::new(),
        }))
    }

    pub async fn serve(
        self,
        storage: ClickHouseStore,
        period: Duration,
        shutdown: CancellationToken,
    ) {
        let mut ticker = lifecycle::interval(period);
        let mut failed = None;
        loop {
            tokio::select! {
                () = shutdown.cancelled() => {
                    if Self::flush(&storage, failed.take()).await.is_none() {
                        Self::flush(&storage, self.take()).await;
                    }
                    return;
                }
                _ = ticker.tick() => {}
                () = self.0.ready.notified(), if failed.is_none() => {}
            }
            let batch = failed.take().or_else(|| self.take());
            failed = Self::flush(&storage, batch).await;
        }
    }

    async fn flush(
        storage: &ClickHouseStore,
        batch: Option<ResourceBatch>,
    ) -> Option<ResourceBatch> {
        let batch = batch?;
        if let Err(error) = storage.insert_resources(batch.token, &batch.windows).await {
            tracing::warn!(error = %format_args!("{error:#}"), "Cannot store UnitIO resource windows");
            return Some(batch);
        }
        None
    }

    fn take(&self) -> Option<ResourceBatch> {
        self.0
            .pending
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
    }
}

impl RecordTraffic for ResourceMeter {
    fn record(&self, increment: ResourceIncrement) {
        let mut pending = self
            .0
            .pending
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let previously_ready = pending.ready(self.0.limit);
        pending.add(increment);
        let notify = !previously_ready && pending.ready(self.0.limit);
        drop(pending);
        if notify {
            self.0.ready.notify_one();
        }
    }
}
