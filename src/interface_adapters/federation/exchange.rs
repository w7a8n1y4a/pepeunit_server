use super::*;
use crypto::Invite;
use futures_util::{StreamExt, stream::BoxStream};
use serde::{Serializer, ser::SerializeMap};
use serde_json::value::RawValue;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Status, Streaming};

pub(crate) struct InviteCache {
    first_iat: i64,
    used: Mutex<AcceptedInvites>,
}

#[derive(Default)]
struct AcceptedInvites {
    entries: HashMap<(String, Uuid), i64>,
    expired_through: i64,
}

impl AcceptedInvites {
    fn expire(&mut self, now_ms: i64) {
        let now = now_ms.div_euclid(1000);
        if now > self.expired_through {
            self.entries.retain(|_, exp| *exp > now);
            self.expired_through = now;
        }
    }
}

impl InviteCache {
    const CAPACITY: usize = 4096;

    pub(crate) fn new(started_at_ms: i64, tolerance_ms: i64) -> Self {
        Self {
            first_iat: (started_at_ms + tolerance_ms).div_euclid(1000) + 1,
            used: Mutex::default(),
        }
    }

    pub(crate) fn expire(&self, now_ms: i64) {
        self.used.lock().unwrap().expire(now_ms);
    }

    pub(crate) fn register(
        &self,
        key: (String, Uuid),
        iat: i64,
        exp: i64,
        now_ms: i64,
    ) -> Result<()> {
        let mut used = self
            .used
            .lock()
            .map_err(|_| anyhow::anyhow!("InvalidSignature"))?;
        used.expire(now_ms);
        ensure!(
            iat >= self.first_iat && exp > used.expired_through && !used.entries.contains_key(&key),
            "InvalidSignature"
        );
        ensure!(used.entries.len() < Self::CAPACITY, "PeerRateLimitExceeded");
        used.entries.insert(key, exp);
        Ok(())
    }
}

fn document(frame: &Frame) -> Result<Vec<u8>> {
    // Keep the original payload bytes, including number formatting and field order,
    // when a gateway verifies a page containing large images.
    let mut bytes = Vec::new();
    let mut writer = serde_json::Serializer::new(&mut bytes);
    let mut doc = writer.serialize_map(Some(4))?;
    doc.serialize_entry("command", &frame.command)?;
    doc.serialize_entry("request_id", &frame.request_id)?;
    doc.serialize_entry("route", &frame.route)?;
    match frame.payload.as_ref() {
        Some(Payload::Request(v)) => {
            doc.serialize_entry("request", serde_json::from_slice::<&RawValue>(v)?)?
        }
        Some(Payload::Response(v)) => {
            doc.serialize_entry("response", serde_json::from_slice::<&RawValue>(v)?)?
        }
        Some(Payload::Error(e)) => doc.serialize_entry("error", e)?,
        _ => bail!("InvalidFrame"),
    }
    doc.end()?;
    Ok(bytes)
}
fn opening(frame: &Frame) -> bool {
    frame.command.is_empty()
        && frame.route.is_empty()
        && frame.request_id.is_empty()
        && frame.signature.is_empty()
}

impl Federation {
    pub(crate) fn grpc_router(&self) -> axum::Router {
        axum::Router::new().route_service(
            "/pepeunit.federation.v1.Federation/{*rpc}",
            wire::federation_server::FederationServer::new(self.clone())
                .max_decoding_message_size(Self::MAX_FRAME)
                .max_encoding_message_size(Self::MAX_FRAME),
        )
    }
    pub(super) fn seal(&self, frame: &mut Frame) -> Result<()> {
        frame.signature = self.0.identity.sign(&document(frame)?)?;
        Ok(())
    }
    pub(super) async fn accept(
        &self,
        mut stream: Streaming<Frame>,
    ) -> Result<BoxStream<'static, Result<Frame, Status>>> {
        let first = stream.message().await?.context("InvalidFrame")?;
        ensure!(opening(&first), "InvalidFrame");
        let Some(Payload::Open(open)) = first.payload else {
            bail!("InvalidFrame")
        };
        let claims = Invite::decode(&open.jwt, self.own(), self.now(), self.timing())?;
        let peer = self.trusted(&claims.iss).await?;
        Invite::verify(&open.jwt, peer.public_key.as_deref().unwrap())?;
        ensure!(claims.protocol_version == "V1", "NoCommonVersion");
        ensure!(
            !self.connected(&claims.iss)
                && !(self.own() < claims.iss.as_str()
                    && self.0.connecting.lock().unwrap().contains(&claims.iss)),
            "DuplicateExchange"
        );
        self.0
            .invites
            .register((claims.iss, claims.jti), claims.iat, claims.exp, self.now())?;
        let signature = self
            .0
            .identity
            .sign(&Invite::acceptance(&open.jwt, "V1")?)?;
        let (tx, rx) = mpsc::channel(32);
        tx.try_send(Frame {
            payload: Some(Payload::Accept(wire::Accept {
                protocol_version: "V1".into(),
                signature,
            })),
            ..Default::default()
        })?;
        self.attach(peer, tx, stream)?;
        Ok(ReceiverStream::new(rx).map(Ok).boxed())
    }
    pub(crate) async fn wait_for_invites(&self) -> Result<()> {
        let wait_ms = self.0.invites.first_iat * 1000 - self.now();
        if wait_ms > 0 {
            tokio::select! {
                _ = self.0.config.shutdown.cancelled() => bail!("StreamClosed"),
                _ = tokio::time::sleep(Duration::from_millis(wait_ms as u64)) => {}
            }
        }
        Ok(())
    }

    pub(super) async fn connect(&self, peer: &EndpointPeer) -> Result<()> {
        let hash = peer.hash()?;
        self.wait_for_invites().await?;
        if self.connected(hash) {
            return Ok(());
        }
        ensure!(!peer.url.is_empty(), "RouteUnavailable");
        ensure!(
            peer.supported_protocol_versions.is_empty()
                || peer.supported_protocol_versions.iter().any(|v| v == "V1"),
            "NoCommonVersion"
        );
        ensure!(
            self.0.connecting.lock().unwrap().insert(hash.into()),
            "DuplicateExchange"
        );
        let result = tokio::time::timeout(self.timing().deadline(), async {
            let client = self.client(&peer.url).await?;
            self.open(peer, client).await
        })
        .await;
        self.0.connecting.lock().unwrap().remove(hash);
        result.context("RequestTimeout")?
    }
    pub(crate) async fn open(
        &self,
        peer: &EndpointPeer,
        mut client: handshake::Client,
    ) -> Result<()> {
        let hash = peer.hash()?;
        let jwt = self
            .0
            .identity
            .invite(hash, self.now() / 1000, self.timing())?;
        let (tx, rx) = mpsc::channel(32);
        tx.try_send(Frame {
            payload: Some(Payload::Open(wire::Open { jwt: jwt.clone() })),
            ..Default::default()
        })?;
        let mut stream = client
            .exchange(ReceiverStream::new(rx))
            .await
            .map_err(|e| {
                if e.code() == tonic::Code::AlreadyExists {
                    anyhow::anyhow!("DuplicateExchange")
                } else {
                    e.into()
                }
            })?
            .into_inner();
        let reply = stream.message().await?.context("StreamClosed")?;
        ensure!(opening(&reply), "InvalidFrame");
        let Some(Payload::Accept(accept)) = reply.payload else {
            bail!("InvalidFrame")
        };
        ensure!(accept.protocol_version == "V1", "NoCommonVersion");
        ensure!(
            verify(
                peer.public_key.as_deref().context("InstanceKeyRequired")?,
                &Invite::acceptance(&jwt, "V1")?,
                &accept.signature
            ),
            "InvalidSignature"
        );
        let current = self.trusted(hash).await?;
        self.attach(current, tx, stream)
    }
    fn attach(
        &self,
        peer: EndpointPeer,
        tx: mpsc::Sender<Frame>,
        stream: Streaming<Frame>,
    ) -> Result<()> {
        let who = peer.hash()?.to_owned();
        let id = Uuid::new_v4();
        let cancel = self.0.config.shutdown.child_token();
        {
            let mut active = self.0.sessions.lock().unwrap();
            ensure!(!active.contains_key(&who), "DuplicateExchange");
            active.insert(
                who.clone(),
                Session {
                    id,
                    tx,
                    cancel: cancel.clone(),
                },
            );
        }
        let node = self.clone();
        self.0.tasks.spawn(async move {
            tokio::select! {
                _ = cancel.cancelled() => {}
                result = node.receive(&peer, stream) => {
                    if let Err(error) = result {
                        tracing::debug!(%who, %error, "Exchange closed");
                    }
                }
            }
            cancel.cancel();
            let removed = {
                let mut sessions = node.0.sessions.lock().unwrap();
                if sessions.get(&who).is_some_and(|s| s.id == id) {
                    sessions.remove(&who);
                    true
                } else {
                    false
                }
            };
            if removed {
                node.0
                    .pending
                    .lock()
                    .unwrap()
                    .retain(|_, p| p.path[1] != who);
                node.0
                    .snapshots
                    .lock()
                    .unwrap()
                    .retain(|(hash, _), _| hash != &who);
            }
        });
        Ok(())
    }

    async fn receive(&self, peer: &EndpointPeer, mut stream: Streaming<Frame>) -> Result<()> {
        let who = peer.hash()?;
        self.trusted(who).await?;
        self.wake();
        let mut pushes = std::collections::HashMap::<String, (usize, usize)>::new();
        while let Some(frame) = stream.message().await? {
            let (ok, suspend) = self.budget(who, prost::Message::encoded_len(&frame), 256);
            if suspend {
                self.store().suspended(who).await?;
                self.disconnect(who);
                bail!("PeerRateLimitExceeded");
            }
            if !ok {
                continue;
            }
            if let Some(Payload::Push(data)) = &frame.payload {
                let process = async {
                    self.trusted(who).await?;
                    let cmd = Command::parse(&frame.command)?;
                    ensure!(
                        cmd.list_field().is_some()
                            && frame.signature.is_empty()
                            && frame.route.is_empty()
                            && frame.request_id.is_empty(),
                        "InvalidFrame"
                    );
                    let body: Value = serde_json::from_slice(data)?;
                    if body["offset"] != 0 {
                        let (offset, count) =
                            pushes.get(&frame.command).context("InvalidResponse")?;
                        ensure!(
                            body["offset"] == *offset && body["count"] == *count,
                            "InvalidResponse"
                        );
                    }
                    let (next, count) = self.ingest(cmd, body, None).await?;
                    if next < count {
                        pushes.insert(frame.command.clone(), (next, count));
                    } else {
                        pushes.remove(&frame.command);
                    }
                    Ok::<(), anyhow::Error>(())
                };
                if let Err(error) = process.await {
                    pushes.remove(&frame.command);
                    tracing::debug!(%who,%error,"Rejected federation publication");
                }
                continue;
            }
            let Ok(permit) = self.0.requests.clone().try_acquire_owned() else {
                continue;
            };
            let node = self.clone();
            let who = who.to_owned();
            let cancel = self
                .0
                .sessions
                .lock()
                .unwrap()
                .get(&who)
                .context("StreamClosed")?
                .cancel
                .clone();
            let process = async move {
                let _permit = permit;
                tokio::select! {
                    _=cancel.cancelled()=>{},
                    result=tokio::time::timeout(node.timing().deadline(),node.receive_frame(&who,frame))=>{
                        if let Ok(Err(error))=result{tracing::debug!(%who,%error,"Rejected federation frame");}
                    }
                }
            };
            self.0.tasks.spawn(process);
        }
        Ok(())
    }
    async fn receive_frame(&self, who: &str, frame: Frame) -> Result<()> {
        let peer = self.trusted(who).await?;
        if let Some(Payload::SignedBytes(bytes)) = &frame.payload {
            ensure!(
                frame.command.is_empty() && frame.route.is_empty() && frame.request_id.is_empty(),
                "InvalidFrame"
            );
            let body: Value = serde_json::from_slice(bytes)?;
            let path: Vec<String> = serde_json::from_value(body["route"].clone())?;
            let index = route_index(&path, self.own(), who)?;
            // A second gateway checks the origin's key. Only the destination
            // needs bilateral trust with that origin in addition to hop trust.
            let source = if path[0] == who {
                peer.public_key.unwrap()
            } else if index + 1 < path.len() {
                self.resolve_key(&[], &path[0]).await?.1
            } else {
                self.trusted(&path[0]).await?.public_key.unwrap()
            };
            ensure!(verify(&source, bytes, &frame.signature), "InvalidSignature");
            let issued = body["issued_at"].as_i64().context("InvalidFrame")?;
            let expires = body["expires_at"].as_i64().context("InvalidFrame")?;
            let now = self.now();
            ensure!(
                (1..=20000).contains(&expires.saturating_sub(issued))
                    && issued <= now + self.timing().tolerance_ms()
                    && now < expires,
                "InvalidFrame"
            );
            if let Some(next) = path.get(index + 1) {
                return self.forward(next, frame).await;
            }
            return self
                .0
                .links
                .get()
                .context("FederationDisabled")?
                .packet(json!({"signed_bytes":body,"signature":STANDARD.encode(frame.signature)}))
                .await;
        }
        let cmd = Command::parse(&frame.command)?;
        let id = Uuid::parse_str(&frame.request_id)?;
        let signed = !frame.route.is_empty();
        let path = if signed {
            frame.route.clone()
        } else {
            vec![who.to_owned(), self.own().to_owned()]
        };
        let index = route_index(&path, self.own(), who)?;
        let source = &path[0];
        let req = matches!(frame.payload, Some(Payload::Request(_)));
        if signed {
            ensure!(cmd.list_field().is_none(), "InvalidFrame");
            let mut denied = false;
            let key = if cmd == Command::VerifyPeer
                && !matches!(frame.payload, Some(Payload::Error(_)))
            {
                let data = match &frame.payload {
                    Some(Payload::Request(data) | Payload::Response(data)) => data,
                    _ => bail!("InvalidFrame"),
                };
                let body: Value = serde_json::from_slice(data)?;
                let key = STANDARD.decode(body["public_key"].as_str().context("InvalidFrame")?)?;
                let (hash, key) = self.resolve_key(&key, "").await?;
                ensure!(hash == *source, "InvalidSignature");
                key
            } else if source == who {
                peer.public_key.unwrap()
            } else if index + 1 < path.len() {
                self.resolve_key(&[], source).await?.1
            } else {
                let origin = self
                    .store()
                    .endpoint(source)
                    .await?
                    .context("PeerTrustRequired")?;
                ensure!(origin.trust_status != "Blocked", "PeerTrustRequired");
                denied = !origin.trusted();
                origin.public_key.context("InstanceKeyRequired")?
            };
            ensure!(
                verify(&key, &document(&frame)?, &frame.signature),
                "InvalidSignature"
            );
            if denied {
                ensure!(req, "PeerTrustRequired");
                return self
                    .reply(
                        cmd,
                        id,
                        &path,
                        true,
                        Err(anyhow::anyhow!("PeerTrustRequired")),
                    )
                    .await;
            }
        } else {
            ensure!(
                frame.signature.is_empty()
                    && !matches!(cmd, Command::VerifyPeer | Command::NegotiateUnitIOLink),
                "InvalidFrame"
            );
        }
        if req && cmd == Command::GetInstance {
            let mut ids = self.0.received.lock().unwrap();
            let key = (source.to_owned(), id);
            ensure!(ids.len() < 16384 && !ids.contains_key(&key), "InvalidFrame");
            ids.insert(key, Instant::now() + self.timing().deadline());
        }
        if let Some(next) = path.get(index + 1) {
            let sent = self.forward(next, frame).await;
            if sent.is_err() && req {
                return self
                    .reply(
                        cmd,
                        id,
                        &path[..=index],
                        true,
                        Err(anyhow::anyhow!("RouteUnavailable")),
                    )
                    .await;
            }
            return sent;
        }
        match frame.payload {
            Some(Payload::Request(bytes)) => {
                let result = self
                    .handle(&path, cmd, serde_json::from_slice(&bytes)?)
                    .await;
                self.reply(cmd, id, &path, signed, result).await
            }
            Some(Payload::Error(_) | Payload::Response(_)) => {
                let error = matches!(frame.payload, Some(Payload::Error(_)));
                let result = match frame.payload {
                    Some(Payload::Response(bytes)) => Ok(serde_json::from_slice(&bytes)?),
                    Some(Payload::Error(code)) => {
                        ensure!(valid_code(&code), "InvalidFrame");
                        Err(anyhow::anyhow!(code))
                    }
                    _ => unreachable!(),
                };
                let mut all = self.0.pending.lock().unwrap();
                let pending = all.get(&id).context("InvalidFrame")?;
                ensure!(
                    pending.command == frame.command
                        && (pending.path.len() == path.len() || error && signed)
                        && pending.path.iter().take(path.len()).eq(path.iter().rev()),
                    "InvalidFrame"
                );
                let _ = all.remove(&id).unwrap().result.send(result);
                Ok(())
            }
            _ => bail!("InvalidFrame"),
        }
    }
    async fn forward(&self, next: &str, frame: Frame) -> Result<()> {
        ensure!(!self.is_local(), "RouteUnavailable");
        self.trusted(next).await?;
        self.send(next, frame).await
    }
    async fn reply(
        &self,
        cmd: Command,
        id: Uuid,
        path: &[String],
        signed: bool,
        result: Result<Value>,
    ) -> Result<()> {
        let payload = match result {
            Ok(data) => {
                let data = serde_json::to_vec(&data)?;
                if data.len() > Self::MAX_FRAME - 8192 {
                    Payload::Error("ResponseTooLarge".into())
                } else {
                    Payload::Response(data)
                }
            }
            Err(error) => {
                let code = error.to_string();
                Payload::Error(if valid_code(&code) {
                    code
                } else {
                    "InvalidRequest".into()
                })
            }
        };
        let mut frame = Frame {
            command: cmd.name().into(),
            request_id: id.to_string(),
            payload: Some(payload),
            ..Default::default()
        };
        if signed {
            frame.route = path.iter().rev().cloned().collect();
            self.seal(&mut frame)?;
        }
        self.send(&path[path.len() - 2], frame).await
    }
}
fn valid_code(code: &str) -> bool {
    code.len() <= 64
        && code.as_bytes().first().is_some_and(u8::is_ascii_uppercase)
        && code.bytes().all(|c| c.is_ascii_alphanumeric())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signatures_cover_the_original_json_page_and_route() -> Result<()> {
        let mut frame = Frame {
            command: "SearchUnits".into(),
            request_id: "id".into(),
            route: vec!["a".into(), "b".into(), "c".into()],
            payload: Some(Payload::Response(
                br#"{"count":1,"units":[{"name":"\u0061"}]}"#.to_vec(),
            )),
            ..Default::default()
        };
        let expected = br#"{"command":"SearchUnits","request_id":"id","route":["a","b","c"],"response":{"count":1,"units":[{"name":"\u0061"}]}}"#;
        assert_eq!(document(&frame)?, expected);
        frame.payload = Some(Payload::Request(br#"{},"route":[]"#.to_vec()));
        assert!(document(&frame).is_err());
        Ok(())
    }
}
