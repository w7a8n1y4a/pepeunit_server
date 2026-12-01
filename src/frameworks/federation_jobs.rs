use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use futures_util::{StreamExt, stream::FuturesUnordered};
use tokio::sync::Notify;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::lifecycle;
use crate::entities::{federation::CollectionStatus, shared::error_code::ErrorCode};
use crate::interface_adapters::outbound::postgres::PostgresStore;
use crate::use_cases::{
    errors::{ApplicationError, Fault},
    federation::{
        collection::{
            CollectPeer, DiscoveredRepositories, FederationRuntime, PeerCollections, PeerCollector,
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
        let outcome = match scan {
            PeerScan::One(uuid) => self.scan_one(uuid).await,
            PeerScan::All => self.scan_all(Self::MANUAL_MAX_DELAY_SECONDS).await,
        };
        self.publish.notify_one();
        outcome
    }

    async fn scan_one(&self, uuid: Uuid) -> Result<String, ApplicationError> {
        let peer = self.collect.execute(uuid).await?;
        if peer.last_collection_status != Some(CollectionStatus::Success) {
            let message = peer
                .last_collection_error
                .unwrap_or_else(|| format!("Collection {} is failed", peer.url));
            return Err(Fault::peer_invalid(ErrorCode::PeerCollectionFailed, message).into());
        }
        let (scheme, path) = peer.url.split_once("://").context("Malformed peer URL")?;
        let (host, _) = path.split_once('/').context("Peer URL without path")?;
        let ping = peer
            .last_ping
            .context("Peer collection did not report ping")?;
        Ok(format!(
            "Scanned {scheme}://{host}, ping {:.0} ms",
            ping.round_ties_even()
        ))
    }

    async fn scan_all(&self, maximum_delay: u64) -> Result<String, ApplicationError> {
        self.collect.store.federation_settings().await?.enabled()?;
        let peers = self.collect.store.trusted_peers().await?;
        let scanned = peers.len();
        let mut scans: FuturesUnordered<_> = peers
            .into_iter()
            .map(|peer| async move {
                let random = Uuid::new_v4().as_u128();
                let delay = (random % u128::from(maximum_delay + 1)) as u64;
                tokio::time::sleep(Duration::from_secs(delay)).await;
                (peer.uuid, self.collect.execute(peer.uuid).await)
            })
            .collect();
        let mut failed = 0;
        while let Some((uuid, result)) = scans.next().await {
            match result {
                Ok(peer) if peer.last_collection_status == Some(CollectionStatus::Success) => {}
                Ok(_) => failed += 1,
                Err(error) => {
                    failed += 1;
                    tracing::warn!(error_code = error.error_code(), %uuid, %error, "Cannot collect peer");
                }
            }
        }
        Ok(format!("Scanned {scanned}, failed {failed}"))
    }

    async fn periodic(&self) {
        loop {
            tokio::time::sleep(lifecycle::until_hourly_minute(0)).await;
            let result = async {
                if self.collect.store.federation_settings().await?.enabled {
                    self.scan_all(Self::SCHEDULED_MAX_DELAY_SECONDS).await?;
                    self.collect.remove_stale().await?;
                    self.publish.notify_one();
                }
                Ok::<_, ApplicationError>(())
            }
            .await;
            if let Err(error) = result {
                tracing::warn!(error_code = error.error_code(), %error, "Scheduled peer collection failed");
            }
        }
    }
}
