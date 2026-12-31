use super::job_limits::{Job, JobLimits};
use crate::entities::operations::OperationTargets;
use crate::interface_adapters::{federation::Federation, outbound::postgres::PostgresStore};
use crate::use_cases::{
    errors::ApplicationError,
    federation::management::{FederationScheduler, PeerScan, ScheduledScan},
    operations::{CreateOperation, FinishOperation},
};
use anyhow::{Context, Result};
use std::time::Duration;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

#[derive(Clone)]
pub(super) struct FederationJobs {
    pub node: Federation,
    store: PostgresStore,
    tasks: TaskTracker,
    shutdown: CancellationToken,
    limits: JobLimits,
}
impl FederationJobs {
    pub fn new(
        node: Federation,
        store: PostgresStore,
        shutdown: CancellationToken,
        limits: JobLimits,
    ) -> Self {
        Self {
            node,
            store,
            tasks: TaskTracker::new(),
            shutdown,
            limits,
        }
    }
    pub fn start_periodic(&self) {
        self.node.start();
    }
    pub async fn drain(&self) {
        self.tasks.close();
        self.tasks.wait().await;
        self.node.drain().await;
    }
}
impl FederationScheduler for FederationJobs {
    async fn schedule_scan(
        &self,
        creator: Uuid,
        scan: PeerScan,
        cooldown: Option<Duration>,
    ) -> Result<ScheduledScan, ApplicationError> {
        let store = self.store.clone();
        let start = CreateOperation(store.clone());
        let kind = scan.operation();
        let permit = self.limits.enter(Job::Peer(match scan {
            PeerScan::One(uuid) => Some(uuid),
            PeerScan::All => None,
        }))?;
        let uuid = match cooldown {
            Some(cooldown) => {
                start
                    .execute_after_cooldown(creator, kind, cooldown)
                    .await?
            }
            None => start.execute(creator, kind).await?,
        };
        let shutdown = self.shutdown.clone();
        let worker = self.node.clone();
        let job = self.tasks.spawn(async move {
            let mut targets = OperationTargets::default();
            let outcome = tokio::select! {
                () = shutdown.cancelled() => return,
                outcome = permit.execute(worker.scan(scan, &mut targets)) => outcome,
            };
            if let Err(error) = FinishOperation(store)
                .execute_with_targets(uuid, outcome, targets)
                .await
            {
                tracing::error!(%uuid, %error, "Cannot record federation operation result");
            }
        });
        Ok(ScheduledScan {
            uuid,
            completion: Box::pin(async move {
                job.await.context("Federation scan task failed")?;
                Ok(())
            }),
        })
    }
}
