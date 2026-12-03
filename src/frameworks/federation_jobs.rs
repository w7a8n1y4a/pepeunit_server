use std::{sync::Arc, time::Duration};

use anyhow::Result;
use tokio::sync::Notify;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::lifecycle;
use crate::interface_adapters::outbound::postgres::PostgresStore;
use crate::use_cases::{
    errors::ApplicationError,
    federation::{
        collection::{
            CollectPeer, DiscoveredRepositories, MaintainFederation, PeerCollector, ScanPeers,
        },
        management::{FederationScheduler, PeerScan},
    },
    operations::{CreateOperation, FinishOperation},
};

pub(super) struct FederationJobs<C, D> {
    worker: Arc<FederationWorker<C, D>>,
    tasks: TaskTracker,
    shutdown: CancellationToken,
}

struct FederationWorker<C, D> {
    collect: CollectPeer<PostgresStore, C, D>,
    publish: Arc<Notify>,
}

impl<C: PeerCollector + 'static, D: DiscoveredRepositories + 'static> FederationJobs<C, D> {
    pub fn new(
        collect: CollectPeer<PostgresStore, C, D>,
        publish: Arc<Notify>,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            worker: Arc::new(FederationWorker { collect, publish }),
            tasks: TaskTracker::new(),
            shutdown,
        }
    }

    pub fn start_periodic(&self) {
        let worker = self.worker.clone();
        let shutdown = self.shutdown.clone();
        drop(self.tasks.spawn(async move {
            tokio::select! {
                () = shutdown.cancelled() => {}
                () = worker.periodic() => {}
            }
        }));
    }

    pub async fn drain(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }
}

impl<C, D> Clone for FederationJobs<C, D> {
    fn clone(&self) -> Self {
        Self {
            worker: self.worker.clone(),
            tasks: self.tasks.clone(),
            shutdown: self.shutdown.clone(),
        }
    }
}

impl<C: PeerCollector + 'static, D: DiscoveredRepositories + 'static> FederationScheduler
    for FederationJobs<C, D>
{
    async fn schedule_scan(
        &self,
        creator: Uuid,
        scan: PeerScan,
        cooldown: Option<Duration>,
    ) -> Result<Uuid, ApplicationError> {
        let store = self.worker.collect.store.clone();
        let start = CreateOperation(store.clone());
        let kind = scan.operation();
        let uuid = match cooldown {
            Some(cooldown) => {
                start
                    .execute_after_cooldown(creator, kind, cooldown)
                    .await?
            }
            None => start.execute(creator, kind).await?,
        };
        let shutdown = self.shutdown.clone();
        let worker = self.worker.clone();
        drop(self.tasks.spawn(async move {
            let outcome = tokio::select! {
                () = shutdown.cancelled() => return,
                outcome = worker.run(scan) => outcome,
            };
            if let Err(error) = FinishOperation(store).execute(uuid, outcome).await {
                tracing::error!(%uuid, %error, "Cannot record federation operation result");
            }
        }));
        Ok(uuid)
    }
}

impl<C: PeerCollector, D: DiscoveredRepositories> FederationWorker<C, D> {
    const SCHEDULED_MAX_DELAY_SECONDS: u64 = 3599;
    const MANUAL_MAX_DELAY_SECONDS: u64 = 599;

    async fn run(&self, scan: PeerScan) -> Result<String, ApplicationError> {
        let outcome = ScanPeers(&self.collect)
            .execute(scan, || Self::stagger(Self::MANUAL_MAX_DELAY_SECONDS))
            .await;
        self.publish.notify_one();
        outcome
    }

    fn stagger(maximum_delay: u64) -> tokio::time::Sleep {
        let random = Uuid::new_v4().as_u128();
        let delay = (random % u128::from(maximum_delay + 1)) as u64;
        tokio::time::sleep(Duration::from_secs(delay))
    }

    async fn periodic(&self) {
        loop {
            tokio::time::sleep(lifecycle::until_hourly_minute(0)).await;
            match MaintainFederation(&self.collect)
                .execute(|| Self::stagger(Self::SCHEDULED_MAX_DELAY_SECONDS))
                .await
            {
                Ok(true) => self.publish.notify_one(),
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(error_code = error.error_code(), %error, "Scheduled peer collection failed");
                }
            }
        }
    }
}
