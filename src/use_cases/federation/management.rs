use std::{future::Future, time::Duration};

use anyhow::Result;
use chrono::Utc;
use futures_util::future::BoxFuture;
use uuid::Uuid;

use crate::entities::{
    federation::{Peer, PeerAddress, PeerAddressError, PeerTrust},
    identity::{Agent, UserRole},
    operations::OperationKind,
    shared::error_code::ErrorCode,
};
use crate::use_cases::{
    errors::{ApplicationError, Fault},
    identity::authorization::Authorization,
};

use super::collection::{FederationRuntime, FederationSettings};

#[derive(serde::Serialize)]
pub struct PeerCandidate<'a> {
    pub url: String,
    pub hash: &'a str,
    pub relays: Vec<&'a str>,
}

impl<'a> PeerCandidate<'a> {
    const MAX_RELAYS: usize = 16;

    pub fn from_announcement(
        item: &'a serde_json::Value,
        own_key: &str,
        own_url: Option<&str>,
    ) -> Option<Self> {
        use super::protocol::{fingerprint_valid, public_address};

        let hash = item["instance_key_hash"].as_str()?;
        if !fingerprint_valid(hash) || hash == own_key {
            return None;
        }
        if let Some(address) = item["url"].as_str() {
            let url = public_address(address).ok()?;
            return (own_url != Some(url.as_str())).then_some(Self {
                url,
                hash,
                relays: Vec::new(),
            });
        }
        let relays = item["relay_instance_key_hashes"].as_array()?;
        if !(1..=Self::MAX_RELAYS).contains(&relays.len()) {
            return None;
        }
        let relays = relays
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .filter(|relay| *relay != hash && *relay != own_key && fingerprint_valid(relay))
            })
            .collect::<Option<_>>()?;
        Some(Self {
            url: String::new(),
            hash,
            relays,
        })
    }
}

pub struct RemovedPeer {
    pub instance_key_hash: Option<String>,
}

pub trait PeerManagement: Send + Sync {
    fn find_peer(&self, uuid: Uuid) -> impl Future<Output = Result<Option<Peer>>> + Send;
    fn insert_peer(&self, peer: &Peer) -> impl Future<Output = Result<bool>> + Send;
    fn update_peer_trust(
        &self,
        uuid: Uuid,
        trust: PeerTrust,
        key: Option<&str>,
        reason: Option<&str>,
    ) -> impl Future<Output = Result<Option<Peer>>> + Send;
    fn remove_peer(&self, uuid: Uuid) -> impl Future<Output = Result<Option<RemovedPeer>>> + Send;
}

#[derive(Clone, Copy)]
pub enum PeerScan {
    One(Uuid),
    All,
}

impl PeerScan {
    pub fn operation(self) -> OperationKind {
        match self {
            Self::One(_) => OperationKind::ScanPeer,
            Self::All => OperationKind::ScanAllPeers,
        }
    }
}

pub struct ScheduledScan {
    pub uuid: Uuid,
    pub completion: BoxFuture<'static, Result<(), ApplicationError>>,
}

pub trait FederationScheduler: Send + Sync {
    fn schedule_scan(
        &self,
        creator: Uuid,
        scan: PeerScan,
        cooldown: Option<Duration>,
    ) -> impl Future<Output = Result<ScheduledScan, ApplicationError>> + Send;
}

pub struct RegisterPeer<R>(pub R);
pub struct ReadPeer<R>(pub R);
pub struct ReadPeerScanAccess<R>(pub R);
pub struct ChangePeerTrust<R>(pub R);
pub struct RemovePeer<R>(pub R);
pub struct SchedulePeerScan<R, S> {
    pub store: R,
    pub scheduler: S,
}

impl<R: PeerManagement> RegisterPeer<R> {
    pub async fn execute(&self, agent: &Agent, url: &str) -> Result<Peer, ApplicationError> {
        Authorization(agent).user(UserRole::Admin)?;
        let url = super::protocol::public_address(url).map_err(|_| {
            Fault::peer_invalid(ErrorCode::PeerUrlEndpoint, "Expected a public HTTPS origin")
        })?;
        let peer = Peer::new(url, PeerTrust::New, Utc::now());
        if !self.0.insert_peer(&peer).await? {
            return Err(Fault::peer_invalid(
                ErrorCode::PeerUrlExists,
                format!("Url \"{}\" is exist", peer.url),
            )
            .into());
        }
        Ok(peer)
    }
}

impl<R: PeerManagement> ReadPeer<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<Peer, ApplicationError> {
        Authorization(agent).user(UserRole::User)?;
        let mut peer = require_peer(self.0.find_peer(uuid).await?)?;
        if !super::can_moderate(agent) {
            if peer.trust_status == PeerTrust::Blocking {
                return Err(missing_peer().into());
            }
            peer.last_collection_error = None;
        }
        Ok(peer)
    }
}

impl<R: FederationRuntime> ReadPeerScanAccess<R> {
    pub async fn execute(&self, agent: &Agent) -> Result<bool, ApplicationError> {
        if Authorization(agent).user(UserRole::Admin).is_err() {
            return Ok(false);
        }
        Ok(self.0.federation_settings().await?.enabled)
    }
}

impl<R: PeerManagement> ChangePeerTrust<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        trust: PeerTrust,
        key: Option<&str>,
        reason: Option<&str>,
    ) -> Result<Peer, ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        let peer = require_peer(self.0.find_peer(uuid).await?)?;
        let valid = match trust {
            PeerTrust::New => false,
            PeerTrust::Pending => {
                peer.public_key.is_some() || peer.trust_status == PeerTrust::Blocking
            }
            PeerTrust::Trust => {
                peer.trust_status == PeerTrust::Pending
                    && peer.public_key.is_some()
                    && key.is_some()
                    && key == peer.instance_key_hash.as_deref()
            }
            PeerTrust::Blocking => matches!(
                reason,
                Some("ExcessiveLoad" | "AbnormalTraffic" | "SuspectedFraud" | "Other")
            ),
        };
        if !valid {
            return Err(Fault::peer_invalid(
                ErrorCode::PeerTrustStatusInvalid,
                "Verify the peer fingerprint or select a block reason",
            )
            .into());
        }
        let trust = if trust == PeerTrust::Pending && peer.public_key.is_none() {
            PeerTrust::New
        } else {
            trust
        };
        Ok(require_peer(
            self.0
                .update_peer_trust(uuid, trust, peer.instance_key_hash.as_deref(), reason)
                .await?,
        )?)
    }
}

impl<R: PeerManagement> RemovePeer<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<RemovedPeer, ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        Ok(self.0.remove_peer(uuid).await?.ok_or_else(missing_peer)?)
    }
}

impl<R: PeerManagement + FederationRuntime, S: FederationScheduler> SchedulePeerScan<R, S> {
    const SCAN_ALL_COOLDOWN: Duration = Duration::from_secs(600);

    pub async fn execute(
        &self,
        agent: &Agent,
        scan: PeerScan,
    ) -> Result<ScheduledScan, ApplicationError> {
        let creator = Authorization(agent).user(UserRole::Admin)?.uuid;
        FederationSettings::enabled(self.store.federation_settings().await?)?;
        let cooldown = match scan {
            PeerScan::One(uuid) => {
                require_peer(self.store.find_peer(uuid).await?)?;
                None
            }
            PeerScan::All => Some(Self::SCAN_ALL_COOLDOWN),
        };
        self.scheduler.schedule_scan(creator, scan, cooldown).await
    }
}

pub(super) fn require_peer(peer: Option<Peer>) -> Result<Peer, Fault> {
    peer.ok_or_else(missing_peer)
}

fn missing_peer() -> Fault {
    Fault::invalid(ErrorCode::PeerNotFound, "Peer does not exist")
}

pub fn normalize_peer_address(url: &str) -> Result<String, ApplicationError> {
    PeerAddress::normalize(url).map_err(|error| {
        let code = match error {
            PeerAddressError::Scheme => ErrorCode::PeerUrlScheme,
            PeerAddressError::Host => ErrorCode::PeerUrlHost,
            PeerAddressError::Query => ErrorCode::PeerUrlQuery,
            PeerAddressError::Credentials => ErrorCode::PeerUrlCredentials,
            PeerAddressError::Endpoint => ErrorCode::PeerUrlEndpoint,
            PeerAddressError::Syntax(error) => return anyhow::Error::new(error).into(),
        };
        Fault::peer_invalid(code, error.to_string()).into()
    })
}
