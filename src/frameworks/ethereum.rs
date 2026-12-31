use std::time::Duration;

use anyhow::Result;
use tokio::time::Instant;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use crate::interface_adapters::outbound::{ethereum::EthereumRpc, postgres::PostgresStore};
use crate::use_cases::ethereum::SyncDeposits;

pub(super) struct EthereumJobs(TaskTracker);

#[derive(Default)]
pub(crate) struct Schedule {
    failures: u32,
}

impl Schedule {
    const INTERVAL: u64 = 300;
    const JITTER: u64 = 30;

    pub(crate) fn initial(random: u64) -> Duration {
        Duration::from_millis(random % (Self::INTERVAL * 1000))
    }

    pub(crate) fn delay(
        &mut self,
        outcome: &Result<bool>,
        elapsed: Duration,
        random: u64,
    ) -> Duration {
        if let Ok(more) = outcome {
            self.failures = 0;
            if *more {
                return Duration::from_secs(10 + random % 16);
            }
            let period = Self::INTERVAL - Self::JITTER + random % (2 * Self::JITTER + 1);
            Duration::from_secs(period)
                .saturating_sub(elapsed)
                .max(Duration::from_secs(10))
        } else {
            let backoff = 30 << self.failures;
            self.failures = (self.failures + 1).min(4);
            Duration::from_secs(backoff + random % (backoff / 4 + 1))
        }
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
            let mut schedule = Schedule::default();
            let mut pause = Schedule::initial(Uuid::new_v4().as_u64_pair().1);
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
                let jitter = Uuid::new_v4().as_u64_pair().1;
                pause = schedule.delay(&outcome, start.elapsed(), jitter);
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
