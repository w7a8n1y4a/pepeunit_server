pub mod collection;
pub mod management;

use std::future::Future;

use anyhow::Result;

use crate::entities::federation::Peer;
use crate::entities::instances::PublicRepository;
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::instances::PublishedSnapshot;
use crate::use_cases::pagination::{Page, PageRequest, Paged};

pub trait PeerStore: Send + Sync {
    fn list(
        &self,
        trust: &[String],
        page: Page,
    ) -> impl Future<Output = Result<Paged<Peer>>> + Send;
    fn addresses(&self, page: Page) -> impl Future<Output = Result<Paged<String>>> + Send;
}

pub struct ReadPeers<R>(pub R);
pub struct ReadPeerAddresses<R>(pub R);
pub struct ReadPublicRepositories;

impl<R: PeerStore> ReadPeers<R> {
    pub async fn execute(
        &self,
        trust: &[String],
        requested: PageRequest,
        maximum: i32,
    ) -> Result<Paged<Peer>, ApplicationError> {
        let page = requested.validate(maximum)?;
        Ok(self.0.list(trust, page).await?)
    }
}

impl<R: PeerStore> ReadPeerAddresses<R> {
    pub async fn execute(
        &self,
        requested: PageRequest,
        maximum: i32,
    ) -> Result<Paged<String>, ApplicationError> {
        let page = requested.validate(maximum)?;
        Ok(self.0.addresses(page).await?)
    }
}

impl ReadPublicRepositories {
    pub fn execute(
        &self,
        requested: PageRequest,
        maximum: i32,
        snapshot: &PublishedSnapshot,
    ) -> Result<Paged<PublicRepository>, ApplicationError> {
        let page = requested.validate(maximum)?;
        Ok(page.slice(&snapshot.repositories))
    }
}
