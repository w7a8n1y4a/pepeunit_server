use super::*;
use crate::entities::operations::{OperationTarget, OperationTargets};
use crate::use_cases::{errors::ApplicationError, federation::management::PeerScan};
use futures_util::{StreamExt, stream};
use std::collections::hash_map::Entry;

struct PeerRoute {
    url: String,
    relays: Vec<String>,
    changed: Instant,
}

#[derive(Default)]
pub(super) struct PeerUpdates(HashMap<String, PeerRoute>);

impl PeerUpdates {
    const WINDOW: Duration = Duration::from_secs(72 * 3600);

    fn observe(&mut self, trusted: &HashMap<&str, &EndpointPeer>, now: Instant) {
        for (&hash, peer) in trusted {
            if self.0.get(hash).is_some_and(|route| {
                route.url == peer.url && route.relays == peer.relay_instance_key_hashes
            }) {
                continue;
            }
            self.0.insert(
                hash.to_owned(),
                PeerRoute {
                    url: peer.url.clone(),
                    relays: peer.relay_instance_key_hashes.clone(),
                    changed: now,
                },
            );
        }
        self.0.retain(|hash, _| trusted.contains_key(hash.as_str()));
    }

    pub(super) fn recent(&self, now: Instant) -> Vec<String> {
        self.0
            .iter()
            .filter(|(_, route)| now.duration_since(route.changed) < Self::WINDOW)
            .map(|(key, _)| key.clone())
            .collect()
    }
}

struct Scanning<'a>(&'a Network, Uuid);
impl Drop for Scanning<'_> {
    fn drop(&mut self) {
        let completed = self.0.scanning.lock().unwrap().remove(&self.1);
        if let Some(completed) = completed {
            completed.notify_waiters();
        }
    }
}
impl Federation {
    pub(crate) fn wake(&self) {
        self.0.wake.notify_one();
    }
    pub(super) fn period(&self, peer: &EndpointPeer) -> f64 {
        if self.is_local() || peer.url.is_empty() {
            3600.
        } else {
            self.timing().federation_publication_interval
        }
    }
    pub(super) fn verify_changed_address(&self, peer: EndpointPeer) {
        let node = self.clone();
        let Ok(permit) = self.0.admission.clone().try_acquire_owned() else {
            return;
        };
        self.0.tasks.spawn(async move {
            let _permit = permit;
            tokio::select! {
                _ = node.0.config.shutdown.cancelled() => {}
                result = node.check_address(&peer) => {
                    if let Err(error) = result {
                        tracing::warn!(%error, "Federation address change rejected");
                    }
                }
            }
        });
    }
    pub(crate) fn start(&self) {
        let node = self.clone();
        let mut queue = self.0.queue.lock().unwrap().take().unwrap();
        self.0.tasks.spawn(async move {
            let imports = async {
                while let Some(repo) = queue.recv().await {
                    if node.timing().enabled {
                        (node.0.import)(repo).await;
                    }
                }
            };
            tokio::select! {
                _ = node.0.config.shutdown.cancelled() => {}
                _ = node.poll_peers() => {}
                _ = node.sync_clock() => {}
                _ = imports => {}
            }
        });
    }
    async fn sync_clock(&self) {
        let mut ntp = tokio::time::interval(Duration::from_secs(3600));
        ntp.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ntp.tick().await;
            let source = &self.0.config.ntp;
            if !source.is_empty() && self.timing().enabled {
                let sync = self.0.clock.sync(source, self.timing().tolerance_ms());
                if !matches!(
                    tokio::time::timeout(Duration::from_secs(5), sync).await,
                    Ok(Ok(()))
                ) {
                    tracing::error!(
                        "Federation time synchronization failed: NTP sample unavailable"
                    );
                }
            }
        }
    }
    async fn poll_peers(&self) {
        loop {
            if let Err(error) = self.maintenance().await {
                tracing::warn!(%error, "Federation maintenance failed");
            }
            tokio::select! {
                _ = self.0.wake.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(5)) => {}
            }
        }
    }
    pub(crate) async fn drain(&self) {
        self.0.tasks.close();
        self.0.tasks.wait().await;
    }
    pub(crate) async fn refresh(&self) -> Result<()> {
        if let Ok(new) = self.store().federation_timing().await {
            let old = self.0.timing.swap(Arc::new(new));
            if !self.is_local()
                && old.federation_publication_interval != new.federation_publication_interval
            {
                self.store()
                    .reschedule(new.federation_publication_interval)
                    .await?;
            }
        }
        if !self.timing().enabled {
            let active = self
                .0
                .sessions
                .lock()
                .unwrap()
                .keys()
                .cloned()
                .collect::<Vec<_>>();
            for who in active {
                self.disconnect(&who);
            }
            self.0.challenges.lock().unwrap().clear();
            self.0.deferred.lock().unwrap().clear();
        }
        Ok(())
    }
    async fn maintenance(&self) -> Result<()> {
        self.refresh().await?;
        self.0.invites.expire(self.now());
        self.0
            .received
            .lock()
            .unwrap()
            .retain(|_, until| *until > Instant::now());
        self.0
            .budgets
            .lock()
            .unwrap()
            .retain(|_, b| b.since.elapsed() < Duration::from_secs(60));
        self.0
            .snapshots
            .lock()
            .unwrap()
            .retain(|_, s| s.until > Instant::now());
        self.0.challenges.lock().unwrap().retain(|_, c| c.live());
        for hash in self.store().expire_peers().await? {
            self.disconnect(&hash);
        }
        let peers = self.store().endpoints().await?;
        let enabled = self.timing().enabled;
        let mut trusted = HashMap::new();
        let mut pending = HashSet::new();
        for peer in peers.iter().filter(|peer| peer.trusted()) {
            trusted.insert(peer.hash()?, peer);
            if !peer.fresh {
                pending.insert(peer.uuid);
            }
        }
        self.0
            .deferred
            .lock()
            .unwrap()
            .retain(|id, _| pending.contains(id));
        let disconnect = self
            .0
            .sessions
            .lock()
            .unwrap()
            .keys()
            .filter(|who| !enabled || !trusted.contains_key(who.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        for who in disconnect {
            self.disconnect(&who);
        }
        if !enabled {
            return Ok(());
        }
        self.0
            .peer_updates
            .lock()
            .unwrap()
            .observe(&trusted, Instant::now());
        stream::iter(peers)
            .for_each_concurrent(8, |peer| async move {
                let first_pull = peer.trusted()
                    && peer.needs_schedule
                    && peer.hash().is_ok_and(|hash| self.connected(hash));
                let waiting = self.0.deferred.lock().unwrap().contains_key(&peer.uuid);
                if (peer.poll_due || peer.publish_due || first_pull || waiting)
                    && peer.trust_status != "Blocked"
                    && let Err(error) = self.scan_peer(&peer, false).await
                {
                    tracing::debug!(id=%peer.uuid,%error,"Federation poll failed");
                }
            })
            .await;
        Ok(())
    }
    pub(crate) async fn scan(
        &self,
        scan: PeerScan,
        targets: &mut OperationTargets,
    ) -> Result<String, ApplicationError> {
        let target = |peer: &EndpointPeer| OperationTarget::Peer {
            peer_uuid: peer.uuid,
            url: peer.url.clone(),
            instance_key_hash: peer.instance_key_hash.clone().unwrap_or_default(),
        };
        match scan {
            PeerScan::One(id) => {
                let peer = self
                    .store()
                    .endpoint_by_uuid(id)
                    .await?
                    .context("Unknown peer")?;
                targets.add(target(&peer));
                self.scan_peer(&peer, true).await?;
            }
            PeerScan::All => {
                let peers = self.store().endpoints().await?;
                let mut scans = stream::iter(peers.into_iter().filter(EndpointPeer::trusted))
                    .map(|peer| async move {
                        let outcome = self.scan_peer(&peer, true).await;
                        (peer, outcome)
                    })
                    .buffer_unordered(8);
                while let Some((peer, outcome)) = scans.next().await {
                    if let Err(error) = outcome {
                        tracing::debug!(%error,"Manual peer scan failed");
                        targets.add(target(&peer));
                    }
                }
            }
        }
        Ok("Federation scan complete".to_owned())
    }
    async fn scan_peer(&self, peer: &EndpointPeer, manual: bool) -> Result<()> {
        ensure!(
            self.timing().enabled && peer.trust_status != "Blocked",
            "PeerTrustRequired"
        );
        let pending = match self.0.scanning.lock().unwrap().entry(peer.uuid) {
            Entry::Occupied(entry) => Some(entry.get().clone().notified_owned()),
            Entry::Vacant(entry) => {
                entry.insert(Arc::default());
                None
            }
        };
        if let Some(done) = pending {
            if manual {
                done.await;
            }
            return Ok(());
        }
        let _guard = Scanning(&self.0, peer.uuid);
        let scheduled = peer.poll_due || manual;
        let poll = scheduled || self.0.deferred.lock().unwrap().contains_key(&peer.uuid);
        if scheduled {
            self.store().attempted(peer.uuid, manual).await?;
        }
        let result = if peer.trusted() {
            self.poll_trusted(peer, poll, manual).await
        } else if peer.url.is_empty() {
            self.verify_remote(peer).await
        } else {
            self.check_address(peer).await
        };
        if let Err(ref err) = result {
            let message = err.to_string();
            if message == "DuplicateExchange" {
                return Ok(());
            }
            if message == "PeerKeyMismatch" {
                self.store()
                    .key_conflict(&peer.url, peer.hash().unwrap_or_default())
                    .await?;
                tracing::warn!(id=%peer.uuid,"Peer key mismatch");
            }
            self.store().collection_failed(peer.uuid, &message).await?;
        }
        result
    }
    async fn poll_trusted(&self, peer: &EndpointPeer, poll: bool, manual: bool) -> Result<()> {
        let hash = peer.hash()?;
        let publish = peer.publish_due
            && self
                .store()
                .claim_publication(peer.uuid, self.period(peer))
                .await?;
        if poll && !peer.url.is_empty() && !self.connected(hash) {
            self.connect(peer).await?;
        }
        let direct = self.connected(hash);
        let first = direct
            && peer.needs_schedule
            && self
                .store()
                .schedule_publication(peer.uuid, self.period(peer))
                .await?;
        let get = async {
            if (poll || first) && (manual || self.own() < hash && !peer.fresh) {
                let path = self.path(hash, None).await;
                if !manual && path.is_err() && peer.url.is_empty() {
                    let hour = self.now() / 3600000;
                    let mut waiting = self.0.deferred.lock().unwrap();
                    if *waiting.entry(peer.uuid).or_insert(hour) == hour {
                        return Ok(());
                    }
                }
                self.0.deferred.lock().unwrap().remove(&peer.uuid);
                let path = path?;
                let card = self.card().await?;
                let start = Instant::now();
                let response = self.request_on(path, Command::GetInstance, card).await?;
                self.save_card(hash, response, Some(start.elapsed().as_secs_f64() * 1000.))
                    .await?;
            }
            Ok::<(), anyhow::Error>(())
        };
        let lists = async {
            let mut outcome = Ok(());
            if direct {
                for cmd in [Command::ListPeers, Command::ListRepositories] {
                    if first || manual {
                        outcome = outcome.and(self.pull(hash, cmd).await);
                    }
                    if publish {
                        outcome = outcome.and(self.publish(hash, cmd).await);
                    }
                }
            }
            outcome
        };
        let (card, lists) = tokio::join!(get, lists);
        card?;
        if let Err(error) = lists {
            tracing::warn!(%hash,%error,"Federation list exchange failed");
            if manual {
                return Err(error);
            }
        }
        Ok(())
    }
    pub(crate) async fn verify_remote(&self, peer: &EndpointPeer) -> Result<()> {
        let target = peer.hash()?;
        let mut path = vec![self.own().to_owned()];
        if let Some(gateway) = peer
            .relay_instance_key_hashes
            .iter()
            .find(|h| self.connected(h))
        {
            self.trusted(gateway).await?;
            path.push(gateway.clone());
        } else if self.is_local() {
            let gateway = self
                .0
                .sessions
                .lock()
                .unwrap()
                .keys()
                .find(|k| k.as_str() != target)
                .cloned()
                .context("RouteUnavailable")?;
            self.trusted(&gateway).await?;
            path.push(gateway);
            path.push(
                peer.relay_instance_key_hashes
                    .first()
                    .context("RouteUnavailable")?
                    .clone(),
            );
        } else {
            return Ok(());
        }
        path.push(target.to_owned());
        let challenge = STANDARD.encode(crypto::random()?);
        let request = json!({"public_key":STANDARD.encode(&self.0.identity.public),"challenge":challenge,"url":self.0.config.url});

        let start = Instant::now();
        let result = self.request_on(path, Command::VerifyPeer, request).await?;
        ensure!(result["challenge"] == challenge, "InvalidSignature");
        let key = STANDARD.decode(result["public_key"].as_str().context("InvalidSignature")?)?;
        ensure!(crypto::digest(&key) == target, "InvalidSignature");
        let mut verified = peer.clone();
        verified.public_key = Some(key);
        verified.supported_protocol_versions = vec!["V1".into()];
        self.store()
            .verified_endpoint(&verified, &[], start.elapsed().as_secs_f64() * 1000.)
            .await
    }
}
