use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::frameworks::lifecycle;
use crate::interface_adapters::outbound::clickhouse::ClickHouseStore;
use crate::use_cases::telemetry::resources::ResourceMeter;

impl ResourceMeter {
    pub async fn serve(
        self,
        storage: ClickHouseStore,
        period: Duration,
        shutdown: CancellationToken,
    ) {
        let mut ticker = lifecycle::interval(period);
        loop {
            let stop = tokio::select! {
                () = shutdown.cancelled() => true,
                _ = ticker.tick() => false,
                () = self.ready() => false,
            };
            if let Err(error) = self.flush(&storage).await {
                tracing::warn!(error = %format_args!("{error:#}"), "Cannot store UnitIO resource windows");
            }
            if stop {
                break;
            }
        }
    }
}
