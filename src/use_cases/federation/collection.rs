use std::future::Future;

use anyhow::Result;

use crate::entities::{federation::Peer, instances::PublicRepository};
use crate::use_cases::errors::{ApplicationError, Fault};

pub struct FederationSettings {
    pub enabled: bool,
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

pub trait PeerCollections: Send + Sync {
    fn trusted_peers(&self) -> impl Future<Output = Result<Vec<Peer>>> + Send;
}

pub trait DiscoveredRepositories: Send + Sync {
    fn import(
        &self,
        repository: PublicRepository,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;
}
