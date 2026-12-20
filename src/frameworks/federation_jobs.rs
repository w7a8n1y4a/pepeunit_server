use std::{sync::Arc, time::Duration};

use anyhow::Result;
use tokio::sync::Notify;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::{
    job_limits::{Job, JobLimits},
    lifecycle,
};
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
    limits: JobLimits,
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
        limits: JobLimits,
    ) -> Self {
        Self {
            worker: Arc::new(FederationWorker { collect, publish }),
            tasks: TaskTracker::new(),
            shutdown,
            limits,
        }
    }

    pub fn start_periodic(&self) {
        let worker = self.worker.clone();
        let shutdown = self.shutdown.clone();
        let limits = self.limits.clone();
        drop(self.tasks.spawn(async move {
            tokio::select! {
                () = shutdown.cancelled() => {}
                () = async {
                    tokio::join!(
                        worker.initial_local_collection(&limits),
                        worker.periodic(limits.clone()),
                    );
                } => {}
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
            limits: self.limits.clone(),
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
        let worker = self.worker.clone();
        drop(self.tasks.spawn(async move {
            let outcome = tokio::select! {
                () = shutdown.cancelled() => return,
                outcome = permit.execute(worker.run(scan)) => outcome,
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
    const INITIAL_LOCAL_ATTEMPTS: usize = 3;
    const INITIAL_LOCAL_RETRY: Duration = Duration::from_secs(3);

    async fn run(&self, scan: PeerScan) -> Result<String, ApplicationError> {
        if matches!(scan, PeerScan::All) {
            Self::stagger(Self::MANUAL_MAX_DELAY_SECONDS).await;
        }
        let outcome = ScanPeers(&self.collect)
            .execute(scan, || std::future::ready(()))
            .await;
        self.publish.notify_one();
        outcome
    }

    fn stagger(maximum_delay: u64) -> tokio::time::Sleep {
        let random = Uuid::new_v4().as_u128();
        let delay = (random % u128::from(maximum_delay + 1)) as u64;
        tokio::time::sleep(Duration::from_secs(delay))
    }

    async fn collect_unchecked_local(&self, limits: &JobLimits) -> Result<(), ApplicationError> {
        let Some(uuid) = self.collect.uncollected_local_peer().await? else {
            return Ok(());
        };
        let Ok(permit) = limits.enter(Job::Peer(Some(uuid))) else {
            return Ok(());
        };
        permit
            .execute(
                ScanPeers(&self.collect).execute(PeerScan::One(uuid), || std::future::ready(())),
            )
            .await?;
        self.publish.notify_one();
        Ok(())
    }

    async fn initial_local_collection(&self, limits: &JobLimits) {
        for attempt in 1..=Self::INITIAL_LOCAL_ATTEMPTS {
            match self.collect_unchecked_local(limits).await {
                Ok(()) => return,
                Err(error) if attempt == Self::INITIAL_LOCAL_ATTEMPTS => {
                    tracing::warn!(error_code = error.error_code(), %error, "Initial local peer collection failed");
                }
                Err(_) => tokio::time::sleep(Self::INITIAL_LOCAL_RETRY).await,
            }
        }
    }

    async fn periodic(&self, limits: JobLimits) {
        loop {
            tokio::time::sleep(lifecycle::until_hourly_minute(0)).await;
            Self::stagger(Self::SCHEDULED_MAX_DELAY_SECONDS).await;
            let Ok(permit) = limits.enter(Job::Peer(None)) else {
                continue;
            };
            match permit
                .execute(MaintainFederation(&self.collect).execute(|| std::future::ready(())))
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
