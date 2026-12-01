use std::future::Future;

use anyhow::Result;
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Map, Value};
use uuid::Uuid;

use super::management::{PeerManagement, normalize_peer_address, require_peer};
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
}

impl<R: PeerCollections, C: PeerCollector, D: DiscoveredRepositories> CollectPeer<R, C, D> {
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

    pub async fn remove_stale(&self) -> Result<(), ApplicationError> {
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
