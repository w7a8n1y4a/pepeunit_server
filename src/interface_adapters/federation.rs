mod clock;
mod commands;
mod crypto;
mod exchange;
mod handshake;
mod sync;

pub mod wire {
    tonic::include_proto!("pepeunit.federation.v1");
}

use crate::entities::instances::PublicRepository;
use crate::interface_adapters::{
    inbound::http::PublishedView,
    outbound::{
        documents::unit_manifest::UnitManifestRepository,
        postgres::{EndpointPeer, PostgresStore},
    },
};
use crate::use_cases::federation::{
    collection::DiscoveredRepositories,
    protocol::{Command, Timing, route_index},
};
use anyhow::{Context, Result, bail, ensure};
use arc_swap::ArcSwap;
use base64::{Engine, engine::general_purpose::STANDARD};
pub(crate) use crypto::Identity;
use crypto::verify;
pub(crate) use exchange::InviteCache;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;
use wire::{FederationMessage as Frame, federation_message::Payload};

#[tonic::async_trait]
pub trait LinkHandler: Send + Sync + 'static {
    fn cancel_peer(&self, who: &str);
    async fn negotiate(&self, source: &str, request: Value) -> Result<Value>;
    async fn packet(&self, packet: Value) -> Result<()>;
}

#[derive(Clone)]
pub struct Federation(Arc<Network>);

pub(crate) struct Configuration {
    pub store: PostgresStore,
    pub published: Arc<PublishedView>,
    pub url: Option<String>,
    pub manifests: Arc<UnitManifestRepository>,
    pub shutdown: CancellationToken,
    pub ntp: String,
}

type Importer = Box<dyn Fn(PublicRepository) -> BoxFuture<'static, ()> + Send + Sync>;
struct Network {
    config: Configuration,
    identity: Arc<Identity>,
    clock: clock::Clock,
    timing: ArcSwap<Timing>,
    links: OnceLock<Arc<dyn LinkHandler>>,
    import: Importer,
    imports: mpsc::Sender<PublicRepository>,
    queue: Mutex<Option<mpsc::Receiver<PublicRepository>>>,
    wake: tokio::sync::Notify,
    sessions: Mutex<HashMap<String, Session>>,
    invites: InviteCache,
    connecting: Mutex<HashSet<String>>,
    scanning: Mutex<HashMap<Uuid, Arc<tokio::sync::Notify>>>,
    pending: Mutex<HashMap<Uuid, Pending>>,
    received: Mutex<HashMap<(String, Uuid), Instant>>,
    deferred: Mutex<HashMap<Uuid, i64>>,
    peer_updates: Mutex<sync::PeerUpdates>,
    pulls: Mutex<HashSet<(String, String)>>,
    challenges: Mutex<HashMap<Vec<u8>, handshake::Challenge>>,
    snapshots: Mutex<HashMap<(String, String), commands::Snapshot>>,
    requests: Arc<Semaphore>,
    admission: Arc<Semaphore>,
    budgets: Mutex<HashMap<String, Budget>>,
    tasks: TaskTracker,
}
#[derive(Clone)]
struct Session {
    id: Uuid,
    tx: mpsc::Sender<Frame>,
    cancel: CancellationToken,
}
impl Session {
    fn active(&self) -> bool {
        !self.cancel.is_cancelled() && !self.tx.is_closed()
    }
}
struct Pending {
    path: Vec<String>,
    command: String,
    result: oneshot::Sender<Result<Value>>,
}
struct Budget {
    since: Instant,
    count: usize,
    bytes: usize,
    violations: u32,
}

struct Wait<'a>(&'a Network, Uuid);
impl Drop for Wait<'_> {
    fn drop(&mut self) {
        self.0.pending.lock().unwrap().remove(&self.1);
    }
}

impl Federation {
    const MAX_FRAME: usize = 4 * 1024 * 1024;
    const MAX_PENDING: usize = 1024;
    pub(crate) async fn new(
        config: Configuration,
        identity: Arc<Identity>,
        import: impl DiscoveredRepositories + 'static,
    ) -> Result<Self> {
        let clock = clock::Clock::default();
        let started_at = clock.now();
        let timing = config.store.federation_timing().await?;
        config
            .store
            .reset_sessions(config.url.as_deref().unwrap_or(""))
            .await?;
        let import = Arc::new(import);
        let (imports, queue) = mpsc::channel(2048);
        Ok(Self(Arc::new(Network {
            config,
            invites: InviteCache::new(started_at, timing.tolerance_ms()),
            identity,
            timing: ArcSwap::from_pointee(timing),
            clock,
            links: OnceLock::new(),
            import: Box::new(move |repo| {
                let import = import.clone();
                Box::pin(async move {
                    if let Err(error) = import.import(repo).await {
                        tracing::debug!(%error,"Federated repository skipped");
                    }
                })
            }),
            imports,
            queue: Mutex::new(Some(queue)),
            wake: tokio::sync::Notify::new(),
            sessions: Mutex::default(),
            connecting: Mutex::default(),
            scanning: Mutex::default(),
            pending: Mutex::default(),
            received: Mutex::default(),
            deferred: Mutex::default(),
            peer_updates: Mutex::default(),
            pulls: Mutex::default(),
            challenges: Mutex::default(),
            snapshots: Mutex::default(),
            budgets: Mutex::default(),
            requests: Arc::new(Semaphore::new(128)),
            admission: Arc::new(Semaphore::new(32)),
            tasks: TaskTracker::new(),
        })))
    }
    pub fn install_links(&self, links: Arc<dyn LinkHandler>) {
        assert!(self.0.links.set(links).is_ok());
    }
    pub fn fingerprint(&self) -> &str {
        &self.0.identity.hash
    }
    pub fn timing(&self) -> Timing {
        **self.0.timing.load()
    }
    pub(crate) fn own_address(&self) -> Option<&str> {
        self.0.config.url.as_deref()
    }
    pub fn is_local(&self) -> bool {
        self.0.config.url.is_none()
    }
    pub fn sign(&self, data: &[u8]) -> Result<String> {
        Ok(STANDARD.encode(self.0.identity.sign(data)?))
    }
    fn store(&self) -> &PostgresStore {
        &self.0.config.store
    }
    pub(crate) fn now(&self) -> i64 {
        self.0.clock.now()
    }
    fn own(&self) -> &str {
        self.fingerprint()
    }
    pub(crate) fn connected(&self, who: &str) -> bool {
        self.0
            .sessions
            .lock()
            .unwrap()
            .get(who)
            .is_some_and(Session::active)
    }
    pub(crate) fn disconnect(&self, who: &str) {
        if let Some(handler) = self.0.links.get() {
            handler.cancel_peer(who);
        }
        if let Some(s) = self.0.sessions.lock().unwrap().remove(who) {
            s.cancel.cancel();
        }
        self.0
            .pending
            .lock()
            .unwrap()
            .retain(|_, p| !p.path.iter().any(|k| k == who));
        self.0
            .received
            .lock()
            .unwrap()
            .retain(|(hash, _), _| hash != who);
        self.0
            .snapshots
            .lock()
            .unwrap()
            .retain(|(hash, _), _| hash != who);
    }
    async fn trusted(&self, hash: &str) -> Result<EndpointPeer> {
        ensure!(self.timing().enabled, "FederationDisabled");
        self.store()
            .endpoint(hash)
            .await?
            .filter(EndpointPeer::trusted)
            .context("PeerTrustRequired")
    }
    pub async fn verify(&self, who: &str, data: &[u8], signature: &str) -> Result<bool> {
        let peer = self.trusted(who).await?;
        Ok(verify(
            peer.public_key.as_deref().context("InstanceKeyRequired")?,
            data,
            &STANDARD.decode(signature)?,
        ))
    }
    pub async fn path(&self, target: &str, avoid: Option<&[String]>) -> Result<Vec<String>> {
        let ep = self.trusted(target).await?;
        let mut paths = Vec::new();
        if self.connected(target) {
            let direct = vec![self.own().to_owned(), target.into()];
            if avoid != Some(direct.as_slice()) {
                return Ok(direct);
            }
            paths.push(direct);
        }
        if self.is_local() || ep.url.is_empty() {
            let neighbors = self
                .0
                .sessions
                .lock()
                .unwrap()
                .keys()
                .cloned()
                .collect::<Vec<_>>();
            for mid in neighbors {
                if mid == target
                    || !self.connected(&mid)
                    || !self.is_local() && !ep.relay_instance_key_hashes.contains(&mid)
                {
                    continue;
                }
                let Ok(gateway) = self.trusted(&mid).await else {
                    continue;
                };
                if gateway.url.is_empty() {
                    continue;
                }
                if !ep.url.is_empty() || ep.relay_instance_key_hashes.contains(&mid) {
                    paths.push(vec![self.own().to_owned(), mid, target.into()]);
                } else if self.is_local() {
                    for last in &ep.relay_instance_key_hashes {
                        paths.push(vec![
                            self.own().to_owned(),
                            mid.clone(),
                            last.clone(),
                            target.into(),
                        ]);
                    }
                }
            }
        }
        paths.sort_by_key(|path| (Some(path.as_slice()) == avoid, path.len()));
        paths.into_iter().next().context("RouteUnavailable")
    }
    async fn send(&self, who: &str, frame: Frame) -> Result<()> {
        ensure!(self.timing().enabled, "FederationDisabled");
        ensure!(
            prost::Message::encoded_len(&frame) <= Self::MAX_FRAME,
            "ResponseTooLarge"
        );
        let s = self
            .0
            .sessions
            .lock()
            .unwrap()
            .get(who)
            .cloned()
            .context("RouteUnavailable")?;
        ensure!(!s.cancel.is_cancelled(), "StreamClosed");
        s.tx.try_send(frame).map_err(|e| {
            if matches!(e, mpsc::error::TrySendError::Full(_)) {
                anyhow::anyhow!("PeerRateLimitExceeded")
            } else {
                anyhow::anyhow!("StreamClosed")
            }
        })
    }
    pub async fn request(&self, target: &str, command: &str, body: Value) -> Result<Value> {
        let path = self.path(target, None).await?;
        let command = Command::parse(command)?;
        ensure!(
            command.list_field().is_none() || path.len() == 2,
            "PeerTrustRequired"
        );
        self.request_on(path, command, body).await
    }
    async fn request_on(&self, path: Vec<String>, command: Command, body: Value) -> Result<Value> {
        let id = Uuid::new_v4();
        let mut frame = Frame {
            command: command.name().to_owned(),
            request_id: id.to_string(),
            payload: Some(Payload::Request(serde_json::to_vec(&body)?)),
            ..Frame::default()
        };
        if path.len() > 2 || matches!(command, Command::VerifyPeer | Command::NegotiateUnitIOLink) {
            frame.route = path.clone();
            self.seal(&mut frame)?;
        }
        let (tx, rx) = oneshot::channel();
        {
            let mut requests = self.0.pending.lock().unwrap();
            ensure!(requests.len() < Self::MAX_PENDING, "PeerRateLimitExceeded");
            requests.insert(
                id,
                Pending {
                    path: path.clone(),
                    command: frame.command.clone(),
                    result: tx,
                },
            );
        }
        let _guard = Wait(&self.0, id);
        self.send(&path[1], frame).await?;
        tokio::time::timeout(self.timing().deadline(), rx)
            .await
            .context("RequestTimeout")?
            .context("StreamClosed")?
    }
    pub async fn send_packet(&self, packet: Value) -> Result<()> {
        let data = &packet["signed_bytes"];
        let path: Vec<String> = serde_json::from_value(data["route"].clone())?;
        ensure!(
            (2..=4).contains(&path.len()) && path[0] == self.own(),
            "InvalidFrame"
        );
        self.trusted(path.last().unwrap()).await?;
        self.trusted(&path[1]).await?;
        let signature =
            STANDARD.decode(packet["signature"].as_str().context("InvalidSignature")?)?;
        self.send(
            &path[1],
            Frame {
                payload: Some(Payload::SignedBytes(serde_json::to_vec(data)?)),
                signature,
                ..Frame::default()
            },
        )
        .await
    }
    pub(crate) async fn summary(&self, moderator: bool) -> Result<Value> {
        let mut value = self.store().federated_totals(moderator, self.own()).await?;
        let connected = self
            .0
            .sessions
            .lock()
            .unwrap()
            .values()
            .filter(|s| s.active())
            .count();
        value["connected_count"] = json!(connected);
        value["instance_key_hash"] = json!(self.own());
        value["enabled"] = json!(self.timing().enabled);
        value["is_local"] = json!(self.is_local());
        Ok(value)
    }
    fn budget(&self, who: &str, bytes: usize, limit: usize) -> (bool, bool) {
        let mut budgets = self.0.budgets.lock().unwrap();
        if budgets.len() >= 4096 && !budgets.contains_key(who) {
            return (false, false);
        }
        let b = budgets.entry(who.into()).or_insert_with(|| Budget {
            since: Instant::now(),
            count: 0,
            bytes: 0,
            violations: 0,
        });
        if b.since.elapsed() >= Duration::from_secs(1) {
            if b.since.elapsed() > Duration::from_secs(2)
                || b.count <= limit && b.bytes <= Self::MAX_FRAME * 4
            {
                b.violations = 0;
            }
            b.since = Instant::now();
            b.bytes = 0;
            b.count = 0;
        }
        let within_budget = b.count <= limit && b.bytes <= Self::MAX_FRAME * 4;
        b.count += 1;
        b.bytes += bytes;
        let over = b.count > limit || b.bytes > Self::MAX_FRAME * 4;
        if over && within_budget {
            b.violations += 1;
        }
        (!over, b.violations >= 3)
    }
}
