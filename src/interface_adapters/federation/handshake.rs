use super::*;
use crate::{
    interface_adapters::outbound::outbound_network::is_public,
    use_cases::federation::protocol::{check_versions, fingerprint_valid, public_address},
};
use crypto::{announce, digest, key_field, random};
use tonic::{
    Request, Response, Status,
    transport::{Channel, ClientTlsConfig, Endpoint},
};
use wire::{
    OpenGlobalInstanceRequest as Global, OpenGlobalInstanceResponse as GlobalResponse,
    OpenLocalInstanceRequest as Local, OpenLocalInstanceResponse as LocalResponse,
};

pub(super) type Client = wire::federation_client::FederationClient<Channel>;
pub(super) struct Challenge {
    peer: EndpointPeer,
    deprecated: Vec<String>,
    input: Vec<u8>,
    start: Instant,
    deadline: Instant,
}
impl Challenge {
    pub fn live(&self) -> bool {
        self.deadline > Instant::now()
    }
}

const GLOBAL: &str = "OpenGlobalInstance";
const LOCAL: &str = "OpenLocalInstance";

impl From<Global> for Local {
    fn from(g: Global) -> Self {
        Self {
            challenge: g.challenge,
            supported_protocol_versions: g.supported_protocol_versions,
            deprecated_protocol_versions: g.deprecated_protocol_versions,
            public_key: g.public_key,
            instance_key_hash: g.instance_key_hash,
            signature: Vec::new(),
        }
    }
}
impl From<LocalResponse> for GlobalResponse {
    fn from(r: LocalResponse) -> Self {
        Self {
            url: r.url,
            supported_protocol_versions: r.supported_protocol_versions,
            deprecated_protocol_versions: r.deprecated_protocol_versions,
            public_key: r.public_key,
            instance_key_hash: r.instance_key_hash,
            signature: r.signature,
        }
    }
}
impl From<GlobalResponse> for LocalResponse {
    fn from(r: GlobalResponse) -> Self {
        Self {
            url: r.url,
            supported_protocol_versions: r.supported_protocol_versions,
            deprecated_protocol_versions: r.deprecated_protocol_versions,
            public_key: r.public_key,
            instance_key_hash: r.instance_key_hash,
            signature: r.signature,
            challenge: Vec::new(),
        }
    }
}
impl Local {
    fn document(&self, url: Option<&str>) -> Value {
        let mut v = json!({});
        if let Some(url) = url {
            v["url"] = json!(url);
        }
        v["challenge"] = json!(STANDARD.encode(&self.challenge));
        v["supported_protocol_versions"] = json!(self.supported_protocol_versions);
        v["deprecated_protocol_versions"] = json!(self.deprecated_protocol_versions);
        key_field(&mut v, &self.public_key, &self.instance_key_hash);
        v
    }
}
impl LocalResponse {
    fn document(&self) -> Value {
        let mut v = json!({"url":self.url,"supported_protocol_versions":self.supported_protocol_versions,"deprecated_protocol_versions":self.deprecated_protocol_versions});
        key_field(&mut v, &self.public_key, &self.instance_key_hash);
        if !self.challenge.is_empty() {
            v["challenge"] = json!(STANDARD.encode(&self.challenge));
        }
        if !self.signature.is_empty() {
            v["signature"] = json!(STANDARD.encode(&self.signature));
        }
        v
    }
}

pub(super) fn status(error: anyhow::Error) -> Status {
    match error.to_string().as_str() {
        "InvalidFrame" | "InvalidPeerUrl" | "InvalidProtocolVersions" => {
            Status::invalid_argument("InvalidRequest")
        }
        "NoCommonVersion" => Status::failed_precondition("NoCommonVersion"),
        "PeerRateLimitExceeded" => Status::resource_exhausted("PeerRateLimitExceeded"),
        "DuplicateExchange" => Status::already_exists("DuplicateExchange"),
        "RequestTimeout" => Status::deadline_exceeded("RequestTimeout"),
        _ => Status::permission_denied("Access denied"),
    }
}

impl Federation {
    pub(super) async fn client(&self, url: &str) -> Result<Client> {
        let url = public_address(url)?;
        let parsed = url::Url::parse(&url)?;
        let host = parsed
            .host_str()
            .context("InvalidPeerUrl")?
            .trim_matches(['[', ']']);
        let addrs = tokio::net::lookup_host((host, parsed.port().unwrap_or(443)))
            .await?
            .collect::<Vec<_>>();
        ensure!(
            !addrs.is_empty() && addrs.iter().all(|a| is_public(a.ip())),
            "InvalidPeerUrl"
        );
        let addr = addrs[0];
        let endpoint = Endpoint::from_shared(url)?
            .connect_timeout(self.timing().deadline())
            .http2_keep_alive_interval(Duration::from_secs(60))
            .keep_alive_while_idle(true)
            .tls_config(
                ClientTlsConfig::new()
                    .with_native_roots()
                    .domain_name(host.to_owned()),
            )?;
        let channel = endpoint
            .connect_with_connector(tower::service_fn(move |_| async move {
                let stream = tokio::net::TcpStream::connect(addr).await?;
                stream.set_nodelay(true)?;
                Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
            }))
            .await?;
        Ok(Client::new(channel).max_decoding_message_size(Self::MAX_FRAME))
    }
    pub(super) async fn resolve_key(&self, public: &[u8], hash: &str) -> Result<(String, Vec<u8>)> {
        ensure!(
            (public.len() == 2592 && hash.is_empty())
                || (public.is_empty() && fingerprint_valid(hash)),
            "InvalidFrame"
        );
        let fp = if public.is_empty() {
            hash.to_owned()
        } else {
            digest(public)
        };
        ensure!(fp != self.own(), "PeerKeyMismatch");
        let saved = self.store().endpoint(&fp).await?;
        ensure!(
            !saved.as_ref().is_some_and(|p| p.trust_status == "Blocked"),
            "PeerTrustRequired"
        );
        let key = if public.is_empty() {
            saved
                .and_then(|p| p.public_key)
                .context("InstanceKeyRequired")?
        } else {
            public.to_vec()
        };
        ensure!(digest(&key) == fp, "PeerKeyMismatch");
        Ok((fp, key))
    }
    fn admit<T>(&self, r: &Request<T>) -> Result<tokio::sync::OwnedSemaphorePermit> {
        ensure!(
            self.timing().enabled && !self.is_local(),
            "FederationDisabled"
        );
        let source = r
            .remote_addr()
            .or_else(|| {
                r.extensions()
                    .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
                    .map(|info| info.0)
            })
            .map(|addr| addr.ip().to_string())
            .unwrap_or_default();
        ensure!(self.budget(&source, 0, 64).0, "PeerRateLimitExceeded");
        self.0
            .admission
            .clone()
            .try_acquire_owned()
            .context("PeerRateLimitExceeded")
    }
    async fn hello(&self, url: Option<&str>, request: Local) -> Result<LocalResponse> {
        let start = Instant::now();
        ensure!(request.challenge.len() == 32, "InvalidFrame");
        if !request.signature.is_empty() {
            ensure!(
                url.is_none()
                    && request.public_key.is_empty()
                    && request.instance_key_hash.is_empty()
                    && request.supported_protocol_versions.is_empty()
                    && request.deprecated_protocol_versions.is_empty(),
                "InvalidFrame"
            );
            let c = self
                .0
                .challenges
                .lock()
                .unwrap()
                .remove(&request.challenge)
                .context("InvalidFrame")?;
            ensure!(
                c.live()
                    && verify(
                        c.peer.public_key.as_ref().unwrap(),
                        &c.input,
                        &request.signature
                    ),
                "InvalidSignature"
            );
            self.store()
                .verified_endpoint(
                    &c.peer,
                    &c.deprecated,
                    c.start.elapsed().as_secs_f64() * 1000.,
                )
                .await?;
            return Ok(LocalResponse::default());
        }
        check_versions(
            &request.supported_protocol_versions,
            &request.deprecated_protocol_versions,
        )?;
        let (hash, key) = self
            .resolve_key(&request.public_key, &request.instance_key_hash)
            .await?;
        ensure!(self.budget(&hash, 0, 64).0, "PeerRateLimitExceeded");
        let known = self.store().endpoint(&hash).await?;
        let own = self.0.config.url.as_ref().context("FederationDisabled")?;
        let first = request.document(url);
        let mut response = LocalResponse {
            url: own.clone(),
            supported_protocol_versions: vec!["V1".into()],
            ..Default::default()
        };
        if request.public_key.is_empty() {
            response.instance_key_hash = self.own().into();
        } else {
            response.public_key = self.0.identity.public.clone();
        }
        if let Some(address) = url {
            let address = public_address(address)?;
            ensure!(address != *own, "InvalidPeerUrl");
            self.store().check_address(&address, &hash).await?;
            if let Some(mut old) = known {
                if old.url != address && old.public_key.is_some() {
                    old.url = address;
                    self.verify_changed_address(old);
                }
            } else {
                self.store().add_candidate(&address, &hash, &[]).await?;
            }
            response.signature =
                self.0
                    .identity
                    .sign(&announce(GLOBAL, &first, &response.document())?)?;
        } else {
            ensure!(known.is_none_or(|p| p.url.is_empty()), "PeerKeyMismatch");
            self.store()
                .add_candidate("", &hash, &[self.own().into()])
                .await?;
            let candidate = self
                .store()
                .endpoint(&hash)
                .await?
                .context("PeerRateLimitExceeded")?;
            ensure!(
                candidate.url.is_empty() && candidate.trust_status != "Blocked",
                "PeerTrustRequired"
            );
            response.challenge = random()?;
            response.signature =
                self.0
                    .identity
                    .sign(&announce(LOCAL, &first, &response.document())?)?;
            let proof = Challenge {
                input: announce(LOCAL, &first, &response.document())?,
                start,
                deadline: start + self.timing().deadline(),
                deprecated: request.deprecated_protocol_versions,
                peer: EndpointPeer::candidate(
                    candidate.uuid,
                    hash,
                    key,
                    String::new(),
                    vec![self.own().into()],
                    request.supported_protocol_versions,
                ),
            };
            let mut challenges = self.0.challenges.lock().unwrap();
            challenges.retain(|_, c| c.live());
            ensure!(challenges.len() < 512, "PeerRateLimitExceeded");
            challenges.insert(response.challenge.clone(), proof);
        }
        Ok(response)
    }

    pub(super) async fn check_address(&self, peer: &EndpointPeer) -> Result<()> {
        self.probe(peer, self.client(&peer.url)).await
    }
    pub(crate) async fn probe(
        &self,
        peer: &EndpointPeer,
        client: impl std::future::Future<Output = Result<Client>>,
    ) -> Result<()> {
        let start = Instant::now();
        let own = self.0.config.url.as_deref();
        ensure!(Some(peer.url.as_str()) != own, "InvalidPeerUrl");
        let mut request = Local {
            challenge: random()?,
            supported_protocol_versions: vec!["V1".into()],
            ..Default::default()
        };
        if peer.public_key.is_some() {
            request.instance_key_hash = self.own().into();
        } else {
            request.public_key = self.0.identity.public.clone();
        }
        let first = request.document(own);
        let (mut client, mut response) = tokio::time::timeout(self.timing().deadline(), async {
            let mut client = client.await?;
            let response = if let Some(url) = own {
                client
                    .open_global_instance(Global {
                        url: url.into(),
                        challenge: request.challenge,
                        supported_protocol_versions: request.supported_protocol_versions,
                        deprecated_protocol_versions: Vec::new(),
                        public_key: request.public_key,
                        instance_key_hash: request.instance_key_hash,
                    })
                    .await?
                    .into_inner()
                    .into()
            } else {
                client.open_local_instance(request).await?.into_inner()
            };
            Ok::<_, anyhow::Error>((client, response))
        })
        .await
        .context("RequestTimeout")??;
        ensure!(response.url == peer.url, "InvalidPeerUrl");
        check_versions(
            &response.supported_protocol_versions,
            &response.deprecated_protocol_versions,
        )?;
        let (hash, key) = self
            .resolve_key(&response.public_key, &response.instance_key_hash)
            .await?;
        ensure!(
            peer.hash().is_err() || peer.hash()? == hash,
            "PeerKeyMismatch"
        );
        let signature = std::mem::take(&mut response.signature);
        let bytes = announce(
            if own.is_some() { GLOBAL } else { LOCAL },
            &first,
            &response.document(),
        )?;
        ensure!(verify(&key, &bytes, &signature), "InvalidSignature");
        if own.is_none() {
            ensure!(response.challenge.len() == 32, "InvalidFrame");
            response.signature = signature;
            let proof = Local {
                signature: self
                    .0
                    .identity
                    .sign(&announce(LOCAL, &first, &response.document())?)?,
                challenge: response.challenge,
                ..Default::default()
            };
            tokio::time::timeout(self.timing().deadline(), client.open_local_instance(proof))
                .await
                .context("RequestTimeout")??;
        }
        let verified = EndpointPeer::candidate(
            peer.uuid,
            hash,
            key,
            peer.url.clone(),
            vec![],
            response.supported_protocol_versions,
        );
        self.store()
            .verified_endpoint(
                &verified,
                &response.deprecated_protocol_versions,
                start.elapsed().as_secs_f64() * 1000.,
            )
            .await
    }
}
#[tonic::async_trait]
impl wire::federation_server::Federation for Federation {
    async fn open_global_instance(
        &self,
        r: Request<Global>,
    ) -> Result<Response<GlobalResponse>, Status> {
        let _admit = self.admit(&r).map_err(status)?;
        let r = r.into_inner();
        let url = r.url.clone();
        let reply =
            tokio::time::timeout(self.timing().deadline(), self.hello(Some(&url), r.into()))
                .await
                .map_err(|_| Status::deadline_exceeded("RequestTimeout"))?
                .map_err(status)?;
        Ok(Response::new(reply.into()))
    }
    async fn open_local_instance(
        &self,
        r: Request<Local>,
    ) -> Result<Response<LocalResponse>, Status> {
        let _admit = self.admit(&r).map_err(status)?;
        let reply =
            tokio::time::timeout(self.timing().deadline(), self.hello(None, r.into_inner()))
                .await
                .map_err(|_| Status::deadline_exceeded("RequestTimeout"))?
                .map_err(status)?;
        Ok(Response::new(reply))
    }
    type ExchangeStream = futures_util::stream::BoxStream<'static, Result<Frame, Status>>;
    async fn exchange(
        &self,
        r: Request<tonic::Streaming<Frame>>,
    ) -> Result<Response<Self::ExchangeStream>, Status> {
        let _admit = self.admit(&r).map_err(status)?;
        let stream = tokio::time::timeout(self.timing().deadline(), self.accept(r.into_inner()))
            .await
            .map_err(|_| Status::deadline_exceeded("RequestTimeout"))?
            .map_err(status)?;
        Ok(Response::new(stream))
    }
}
