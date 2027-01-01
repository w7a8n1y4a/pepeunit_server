use std::time::Duration;

use anyhow::Result;
use tokio::time::Instant;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::interface_adapters::outbound::{ethereum::EthereumRpc, postgres::PostgresStore};
use crate::use_cases::ethereum::SyncDeposits;

pub(super) struct EthereumJobs(TaskTracker);

pub(crate) struct Schedule;

impl Schedule {
    const INTERVAL: Duration = Duration::from_secs(60);
    const CATCH_UP: Duration = Duration::from_secs(10);

    pub(crate) fn delay(outcome: &Result<bool>, elapsed: Duration) -> Duration {
        if matches!(outcome, Ok(true)) {
            return Self::CATCH_UP;
        }
        Self::INTERVAL
            .saturating_sub(elapsed)
            .max(Duration::from_secs(1))
    }
}

impl EthereumJobs {
    pub fn start(store: PostgresStore, shutdown: CancellationToken) -> Result<Self> {
        let tasks = TaskTracker::new();
        let scan = SyncDeposits {
            ledger: store,
            chain: EthereumRpc::new()?,
        };
        drop(tasks.spawn(async move {
            let mut pause = Duration::ZERO;
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = tokio::time::sleep(pause) => {}
                }
                let start = Instant::now();
                let outcome = tokio::select! {
                    () = shutdown.cancelled() => return,
                    result = scan.execute() => result,
                };
                pause = Schedule::delay(&outcome, start.elapsed());
                if let Err(error) = outcome {
                    tracing::warn!(%error, retry_seconds = pause.as_secs(), "Cannot synchronize Ethereum deposits");
                }
            }
        }));
        Ok(Self(tasks))
    }

    pub async fn drain(&self) {
        self.0.close();
        self.0.wait().await;
    }
}
