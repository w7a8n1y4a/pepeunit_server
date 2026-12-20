use std::sync::Mutex;

use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::entities::{
    federation::{CollectionStatus, Peer, PeerAddress, PeerAddressError, PeerTrust},
    identity::{Agent, UserAgent, UserRole},
    instances::PublicRepository,
    repositories::GitPlatform,
};
use crate::use_cases::{
    errors::ApplicationError,
    federation::{
        collection::{
            CollectPeer, CollectionFailure, DiscoveredRepositories, FederationRuntime,
            FederationSettings, PeerCollection, PeerCollections, PeerCollector,
        },
        management::{PeerManagement, ReadPeer},
    },
};

const LOCAL: &str = "https://local.example/api/v1/instance";
const REMOTE: &str = "https://remote.example/api/v1/instance";
const DISCOVERED: &str = "https://discovered.example/api/v1/instance";
const REPOSITORY: &str = "https://git.example/firmware.git";

struct PeerStore {
    peer: Mutex<Option<Peer>>,
    replacement: Mutex<Option<Peer>>,
    saved: Mutex<Vec<(Uuid, Option<CollectionStatus>)>>,
    inserted: Mutex<Vec<(String, PeerTrust)>>,
}

impl PeerManagement for PeerStore {
    async fn find_peer(&self, uuid: Uuid) -> Result<Option<Peer>> {
        Ok(self
            .replacement
            .lock()
            .unwrap()
            .take_if(|peer| peer.uuid == uuid))
    }

    async fn insert_peer(&self, peer: &Peer) -> Result<bool> {
        self.inserted
            .lock()
            .unwrap()
            .push((peer.url.clone(), peer.trust_status));
        Ok(true)
    }

    async fn update_peer_trust(&self, _: Uuid, _: PeerTrust) -> Result<Option<Peer>> {
        bail!("Unexpected peer trust update")
    }

    async fn remove_peer(&self, _: Uuid) -> Result<bool> {
        bail!("Unexpected peer removal")
    }
}

impl FederationRuntime for PeerStore {
    async fn federation_settings(&self) -> Result<FederationSettings> {
        Ok(FederationSettings {
            enabled: true,
            maximum_page: 20,
            maximum_bytes: 4096,
            retention_days: 7,
        })
    }
}

impl PeerCollections for PeerStore {
    async fn trusted_peers(&self) -> Result<Vec<Peer>> {
        Ok(self
            .peer
            .lock()
            .unwrap()
            .take_if(|peer| peer.trust_status == PeerTrust::Trust)
            .into_iter()
            .collect())
    }

    async fn begin_peer_collection(&self, uuid: Uuid, at: DateTime<Utc>) -> Result<Option<Peer>> {
        let mut peer = self
            .peer
            .lock()
            .unwrap()
            .take_if(|peer| peer.uuid == uuid && peer.trust_status == PeerTrust::Trust);
        if let Some(peer) = &mut peer {
            peer.begin_collection(at);
        }
        Ok(peer)
    }

    async fn store_peer_collection(&self, peer: &Peer) -> Result<bool> {
        if self.replacement.lock().unwrap().is_some() {
            return Ok(false);
        }
        self.saved
            .lock()
            .unwrap()
            .push((peer.uuid, peer.last_collection_status));
        Ok(true)
    }

    async fn remove_stale_peer(&self, _: &Peer) -> Result<()> {
        bail!("Unexpected stale peer removal")
    }
}

struct PeerResponse(Mutex<Option<Result<PeerCollection, CollectionFailure>>>);

impl PeerCollector for PeerResponse {
    async fn collect(
        &self,
        url: &str,
        _: &FederationSettings,
    ) -> Result<PeerCollection, CollectionFailure> {
        assert_eq!(url, REMOTE);
        self.0.lock().unwrap().take().expect("One peer collection")
    }
}

#[derive(Default)]
struct RepositoryImports(Mutex<Vec<String>>);

impl DiscoveredRepositories for RepositoryImports {
    async fn import(&self, repository: PublicRepository) -> Result<(), ApplicationError> {
        self.0.lock().unwrap().push(repository.url);
        Ok(())
    }
}

fn collect_peer(
    peer: Peer,
    replacement: Option<Peer>,
    response: Result<PeerCollection, CollectionFailure>,
) -> CollectPeer<PeerStore, PeerResponse, RepositoryImports> {
    CollectPeer {
        parallel_scans: 4,
        store: PeerStore {
            peer: Mutex::new(Some(peer)),
            replacement: Mutex::new(replacement),
            saved: Mutex::default(),
            inserted: Mutex::default(),
        },
        client: PeerResponse(Mutex::new(Some(response))),
        discovery: RepositoryImports::default(),
        local_address: LOCAL.into(),
    }
}

fn successful_response() -> PeerCollection {
    PeerCollection {
        state: Map::from_iter([("schema_version".into(), Value::from("v1"))]),
        ping: 8.5,
        urls: vec![
            LOCAL.into(),
            DISCOVERED.into(),
            DISCOVERED.into(),
            "https://invalid.example/other-endpoint".into(),
        ],
        repositories: vec![PublicRepository {
            url: REPOSITORY.into(),
            platform: GitPlatform::Gitlab,
        }],
    }
}

async fn startup_collection_selects_only_an_unchecked_trusted_local_peer() -> Result<()> {
    for (url, trust, checked, selected) in [
        (LOCAL, PeerTrust::Trust, false, true),
        (LOCAL, PeerTrust::Trust, true, false),
        (LOCAL, PeerTrust::Blocking, false, false),
        (REMOTE, PeerTrust::Trust, false, false),
    ] {
        let mut peer = Peer::new(url.into(), trust, DateTime::UNIX_EPOCH);
        if checked {
            peer.record_collection(successful_response().state, 8.5, DateTime::UNIX_EPOCH);
        }
        let expected = selected.then_some(peer.uuid);
        let operation = collect_peer(peer, None, Ok(successful_response()));
        assert_eq!(operation.uncollected_local_peer().await?, expected);
    }
    Ok(())
}

async fn federation_discovers_unique_pending_peers_after_a_successful_collection() -> Result<()> {
    let peer = Peer::new(REMOTE.into(), PeerTrust::Trust, DateTime::UNIX_EPOCH);
    let uuid = peer.uuid;
    let operation = collect_peer(peer, None, Ok(successful_response()));

    let collected = operation.execute(uuid).await?;

    assert_eq!(collected.last_ping, Some(8.5));
    assert_eq!(collected.consecutive_success_count, 1);
    assert_eq!(collected.state.unwrap()["schema_version"], "v1");
    assert_eq!(
        operation.store.saved.lock().unwrap().as_slice(),
        [(uuid, Some(CollectionStatus::Success))]
    );
    assert_eq!(
        operation.store.inserted.lock().unwrap().as_slice(),
        [(DISCOVERED.to_owned(), PeerTrust::Pending)]
    );
    assert_eq!(
        operation.discovery.0.lock().unwrap().as_slice(),
        [REPOSITORY]
    );
    Ok(())
}

async fn federation_keeps_the_last_successful_state_after_a_collection_timeout() -> Result<()> {
    let mut peer = Peer::new(REMOTE.into(), PeerTrust::Trust, DateTime::UNIX_EPOCH);
    let uuid = peer.uuid;
    let state = successful_response().state;
    peer.record_collection(state.clone(), 8.5, DateTime::UNIX_EPOCH);
    let response = Err(CollectionFailure {
        status: CollectionStatus::Timeout,
        message: "é".repeat(300),
    });
    let operation = collect_peer(peer, None, response);

    let collected = operation.execute(uuid).await?;

    assert_eq!(
        collected.last_collection_status,
        Some(CollectionStatus::Timeout)
    );
    assert_eq!(collected.consecutive_success_count, 0);
    assert_eq!(collected.last_ping, None);
    assert_eq!(collected.last_success_datetime, Some(DateTime::UNIX_EPOCH));
    assert_eq!(collected.last_collection_error, Some("é".repeat(256)));
    assert_eq!(collected.state, Some(state));
    assert_eq!(
        operation.store.saved.lock().unwrap().as_slice(),
        [(uuid, Some(CollectionStatus::Timeout))]
    );
    assert!(operation.store.inserted.lock().unwrap().is_empty());
    assert!(operation.discovery.0.lock().unwrap().is_empty());
    Ok(())
}

async fn federation_discards_discoveries_when_peer_trust_changes_during_collection() -> Result<()> {
    let peer = Peer::new(REMOTE.into(), PeerTrust::Trust, DateTime::UNIX_EPOCH);
    let uuid = peer.uuid;
    let mut blocked = Peer::new(REMOTE.into(), PeerTrust::Trust, DateTime::UNIX_EPOCH);
    blocked.uuid = uuid;
    blocked.change_trust(PeerTrust::Blocking);
    let operation = collect_peer(peer, Some(blocked), Ok(successful_response()));

    let collected = operation.execute(uuid).await?;

    assert_eq!(collected.trust_status, PeerTrust::Blocking);
    assert_eq!(
        collected.last_collection_status,
        Some(CollectionStatus::Blocking)
    );
    assert!(collected.state.is_none());
    assert!(operation.store.saved.lock().unwrap().is_empty());
    assert!(operation.store.inserted.lock().unwrap().is_empty());
    assert!(operation.discovery.0.lock().unwrap().is_empty());
    Ok(())
}

fn accepts_only_the_fixed_peer_discovery_path() -> Result<()> {
    assert_eq!(PeerAddress::normalize(REMOTE)?, REMOTE);
    assert_eq!(PeerAddress::base(REMOTE)?, "https://remote.example/api/v1");
    for url in [
        "https://remote.example/instance",
        "https://remote.example/proxy/api/v1/instance",
        "https://remote.example/proxy/../api/v1/instance",
        "https://remote.example/api/v2/instance",
    ] {
        assert!(matches!(
            PeerAddress::normalize(url),
            Err(PeerAddressError::Endpoint)
        ));
        assert!(matches!(
            PeerAddress::base(url),
            Err(PeerAddressError::Endpoint)
        ));
    }
    for suffix in ["?", "#", "?value=/instance", "#/instance"] {
        let url = format!("{REMOTE}{suffix}");
        assert!(matches!(
            PeerAddress::normalize(&url),
            Err(PeerAddressError::Query)
        ));
        assert!(matches!(
            PeerAddress::base(&url),
            Err(PeerAddressError::Query)
        ));
    }
    Ok(())
}

async fn restricts_blocked_peers_and_diagnostics_to_moderators() -> Result<()> {
    let account = |role| {
        Agent::User(UserAgent {
            uuid: Uuid::new_v4(),
            role,
        })
    };
    let peer = |trust| {
        let mut peer = Peer::new(REMOTE.into(), trust, Utc::now());
        peer.last_collection_error = Some("Monitoring detail".into());
        let uuid = peer.uuid;
        (
            ReadPeer(PeerStore {
                peer: Mutex::default(),
                replacement: Mutex::new(Some(peer)),
                saved: Mutex::default(),
                inserted: Mutex::default(),
            }),
            uuid,
        )
    };
    let user = account(UserRole::User);
    let admin = account(UserRole::Admin);
    let (reader, uuid) = peer(PeerTrust::Blocking);
    assert!(reader.execute(&user, uuid).await.is_err());
    let (reader, uuid) = peer(PeerTrust::Trust);
    assert!(
        reader
            .execute(&user, uuid)
            .await?
            .last_collection_error
            .is_none()
    );
    let (reader, uuid) = peer(PeerTrust::Blocking);
    assert!(
        reader
            .execute(&admin, uuid)
            .await?
            .last_collection_error
            .is_some()
    );
    Ok(())
}

unit_cases! {
    sync accepts_only_the_fixed_peer_discovery_path,
    async startup_collection_selects_only_an_unchecked_trusted_local_peer,
    async federation_discovers_unique_pending_peers_after_a_successful_collection,
    async federation_keeps_the_last_successful_state_after_a_collection_timeout,
    async federation_discards_discoveries_when_peer_trust_changes_during_collection,
    async restricts_blocked_peers_and_diagnostics_to_moderators,
}
