use std::future::Future;

use anyhow::{Context, Result};
use chrono::{DateTime, TimeDelta, Utc};
use futures_util::{StreamExt, stream};
use serde_json::{Map, Value};
use uuid::Uuid;

use super::management::{PeerManagement, PeerScan, normalize_peer_address, require_peer};
use crate::entities::{
    federation::{CollectionStatus, Peer, PeerTrust},
    instances::PublicRepository,
    shared::error_code::ErrorCode,
};
use crate::use_cases::errors::{ApplicationError, Fault};

pub struct FederationSettings {
    pub enabled: bool,
    pub maximum_page: i32,
    pub maximum_bytes: usize,
    pub retention_days: i32,
}

impl FederationSettings {
    pub fn enabled(self) -> Result<Self, Fault> {
        if self.enabled {
            Ok(self)
        } else {
            Err(Fault::feature_disabled())
        }
    }
}

pub trait FederationRuntime: Send + Sync {
    fn federation_settings(&self) -> impl Future<Output = Result<FederationSettings>> + Send;
}

pub trait PeerCollections: PeerManagement + FederationRuntime {
    fn trusted_peers(&self) -> impl Future<Output = Result<Vec<Peer>>> + Send;
    fn begin_peer_collection(
        &self,
        uuid: Uuid,
        at: DateTime<Utc>,
    ) -> impl Future<Output = Result<Option<Peer>>> + Send;
    fn store_peer_collection(&self, peer: &Peer) -> impl Future<Output = Result<bool>> + Send;
    fn remove_stale_peer(&self, peer: &Peer) -> impl Future<Output = Result<()>> + Send;
}

pub struct PeerCollection {
    pub state: Map<String, Value>,
    pub ping: f64,
    pub urls: Vec<String>,
    pub repositories: Vec<PublicRepository>,
}

pub struct CollectionFailure {
    pub status: CollectionStatus,
    pub message: String,
}

pub trait PeerCollector: Send + Sync {
    fn collect(
        &self,
        url: &str,
        settings: &FederationSettings,
    ) -> impl Future<Output = Result<PeerCollection, CollectionFailure>> + Send;
}

pub trait DiscoveredRepositories: Send + Sync {
    fn import(
        &self,
        repository: PublicRepository,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;
}

pub struct CollectPeer<R, C, D> {
    pub store: R,
    pub client: C,
    pub discovery: D,
    pub local_address: String,
    pub parallel_scans: usize,
}

pub struct ScanPeers<'a, R, C, D>(pub &'a CollectPeer<R, C, D>);
pub struct MaintainFederation<'a, R, C, D>(pub &'a CollectPeer<R, C, D>);

impl<R: PeerCollections, C: PeerCollector, D: DiscoveredRepositories> ScanPeers<'_, R, C, D> {
    pub async fn execute<F: Future<Output = ()> + Send>(
        &self,
        scan: PeerScan,
        wait: impl Fn() -> F + Send + Sync,
    ) -> Result<String, ApplicationError> {
        match scan {
            PeerScan::One(uuid) => self.scan_one(uuid).await,
            PeerScan::All => self.scan_all(&wait).await,
        }
    }

    async fn scan_one(&self, uuid: Uuid) -> Result<String, ApplicationError> {
        let peer = self.0.execute(uuid).await?;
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

    async fn scan_all<F: Future<Output = ()> + Send>(
        &self,
        wait: &(impl Fn() -> F + Sync),
    ) -> Result<String, ApplicationError> {
        self.0.store.federation_settings().await?.enabled()?;
        let peers = self.0.store.trusted_peers().await?;
        let scanned = peers.len();
        let mut scans = stream::iter(peers.into_iter().map(|peer| async move {
            wait().await;
            (peer.uuid, self.0.execute(peer.uuid).await)
        }))
        .buffer_unordered(self.0.parallel_scans);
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
}

impl<R: PeerCollections, C: PeerCollector, D: DiscoveredRepositories>
    MaintainFederation<'_, R, C, D>
{
    pub async fn execute<F: Future<Output = ()> + Send>(
        &self,
        wait: impl Fn() -> F + Send + Sync,
    ) -> Result<bool, ApplicationError> {
        if !self.0.store.federation_settings().await?.enabled {
            return Ok(false);
        }
        ScanPeers(self.0).execute(PeerScan::All, wait).await?;
        self.0.remove_stale().await?;
        Ok(true)
    }
}

impl<R: PeerCollections, C: PeerCollector, D: DiscoveredRepositories> CollectPeer<R, C, D> {
    pub async fn uncollected_local_peer(&self) -> Result<Option<Uuid>> {
        if !self.store.federation_settings().await?.enabled {
            return Ok(None);
        }
        Ok(self
            .store
            .trusted_peers()
            .await?
            .into_iter()
            .find_map(|peer| {
                (peer.url == self.local_address && peer.last_success_datetime.is_none())
                    .then_some(peer.uuid)
            }))
    }

    pub async fn execute(&self, uuid: Uuid) -> Result<Peer, ApplicationError> {
        let settings = self.store.federation_settings().await?.enabled()?;
        let Some(mut peer) = self.store.begin_peer_collection(uuid, Utc::now()).await? else {
            let peer = require_peer(self.store.find_peer(uuid).await?)?;
            return Err(Fault::peer_invalid(
                ErrorCode::PeerCollectionTrust,
                format!("Collection is not available, Peer trust status is {}, but it should have been {}",
                    peer.trust_status.as_wire(), PeerTrust::Trust.as_wire()),
            ).into());
        };
        let collection = match self.client.collect(&peer.url, &settings).await {
            Ok(collection) => collection,
            Err(error) => {
                peer.record_collection_failure(error.status, &error.message);
                if self.store.store_peer_collection(&peer).await? {
                    return Ok(peer);
                }
                return Ok(require_peer(self.store.find_peer(uuid).await?)?);
            }
        };
        peer.record_collection(collection.state, collection.ping, Utc::now());
        if !self.store.store_peer_collection(&peer).await? {
            return Ok(require_peer(self.store.find_peer(uuid).await?)?);
        }
        self.discover(collection.urls, collection.repositories)
            .await;
        Ok(peer)
    }

    async fn remove_stale(&self) -> Result<(), ApplicationError> {
        let settings = self.store.federation_settings().await?.enabled()?;
        let threshold = Utc::now() - TimeDelta::days(i64::from(settings.retention_days));
        for peer in self.store.trusted_peers().await? {
            if peer.last_success_datetime.unwrap_or(peer.create_datetime) >= threshold {
                continue;
            }
            if let Err(error) = self.recheck_stale(peer.uuid).await {
                tracing::warn!(error_code = error.error_code(), uuid = %peer.uuid, %error, "Cannot check stale peer");
            }
        }
        Ok(())
    }

    async fn recheck_stale(&self, uuid: Uuid) -> Result<(), ApplicationError> {
        let peer = self.execute(uuid).await?;
        if peer.last_collection_status != Some(CollectionStatus::Success) {
            self.store.remove_stale_peer(&peer).await?;
        }
        Ok(())
    }

    async fn discover(&self, mut urls: Vec<String>, repositories: Vec<PublicRepository>) {
        urls.sort_unstable();
        urls.dedup();
        for url in urls {
            if let Err(error) = self.discover_peer(&url).await {
                tracing::warn!(error_code = error.error_code(), %url, %error, "Cannot import discovered peer");
            }
        }
        for repository in repositories {
            if let Err(error) = self.discovery.import(repository).await {
                tracing::warn!(error_code = error.error_code(), %error, "Cannot import discovered repository");
            }
        }
    }

    async fn discover_peer(&self, url: &str) -> Result<(), ApplicationError> {
        let url = normalize_peer_address(url)?;
        if url != self.local_address {
            let peer = Peer::new(url, PeerTrust::Pending, Utc::now());
            self.store.insert_peer(&peer).await?;
        }
        Ok(())
    }
}
