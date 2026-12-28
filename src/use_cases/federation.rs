pub mod collection;
pub mod delivery;
pub mod links;
pub mod management;
pub mod protocol;

use std::future::Future;

use anyhow::Result;

use crate::entities::federation::{Peer, PeerTrust};
use crate::entities::identity::{Agent, UserRole};
use crate::entities::instances::PublicRepository;
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::identity::authorization::Authorization;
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

pub(crate) fn can_moderate(agent: &Agent) -> bool {
    Authorization(agent).user(UserRole::Admin).is_ok()
}

impl<R: PeerStore> ReadPeers<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        trust: &[String],
        requested: PageRequest,
        maximum: i32,
    ) -> Result<Paged<Peer>, ApplicationError> {
        Authorization(agent).user(UserRole::User)?;
        let page = requested.validate(maximum)?;
        if can_moderate(agent) {
            return Ok(self.0.list(trust, page).await?);
        }
        let visible: Vec<_> = trust
            .iter()
            .filter(|status| status.as_str() != PeerTrust::Blocking.as_wire())
            .cloned()
            .collect();
        let mut peers = self.0.list(&visible, page).await?;
        for peer in &mut peers.items {
            peer.last_collection_error = None;
        }
        Ok(peers)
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
