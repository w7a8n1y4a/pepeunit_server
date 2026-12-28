use super::*;
use crate::{
    entities::{devices::topics::Direction, repositories::RepositoryAddress},
    use_cases::{
        federation::protocol::{Page, Search, fingerprint_valid, public_address},
        identity::icons::IconStore,
    },
};
use chrono::{DateTime, Utc};

struct Traversal<'a>(&'a Network, (String, String));
impl Drop for Traversal<'_> {
    fn drop(&mut self) {
        self.0.pulls.lock().unwrap().remove(&self.1);
    }
}
pub(super) struct Snapshot {
    rows: Vec<Value>,
    offset: usize,
    pub until: Instant,
}

fn number(body: &Value, field: &str) -> Result<usize> {
    body[field]
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .context("InvalidResponse")
}

fn page(cmd: Command, rows: &[Value], request: Page) -> Result<(Value, usize)> {
    let key = cmd.list_field().context("InvalidRequest")?;
    let count = rows.len();
    let mut end = request.offset.saturating_add(request.limit).min(count);
    ensure!(request.offset <= count, "InvalidRequest");
    loop {
        let body = json!({"limit":request.limit,"offset":request.offset,"count":count,(key):&rows[request.offset..end]});
        if serde_json::to_vec(&body)?.len() <= Federation::MAX_FRAME - 1024 {
            return Ok((body, end));
        }
        ensure!(end > request.offset + 1, "ResponseTooLarge");
        end -= 1;
    }
}

impl Federation {
    pub(crate) async fn card(&self) -> Result<Value> {
        let snapshot = self.0.config.published.snapshot.load_full();
        let data = &snapshot.instance;
        let timing = self.timing();
        let mut instance = json!({});
        if let Some(url) = &self.0.config.url {
            instance["url"] = json!(url);
        }
        instance["version"] = json!(data.version);
        instance["license"] = json!(data.license);
        if !self.is_local() {
            instance["swagger"] = json!(data.swagger);
        }
        instance["telegram_bot"] = json!(data.telegram_bot);
        instance["contacts"] = json!(data.contacts);
        instance["latitude"] = json!(data.latitude);
        instance["longitude"] = json!(data.longitude);
        instance["supported_protocol_versions"] = json!(["V1"]);
        instance["deprecated_protocol_versions"] = json!([]);
        instance["feature_flags"] = json!(data.feature_flags);
        instance["settings"] = json!({
            "pu_instance_grpc_timeout": timing.grpc_timeout,
            "pu_instance_unit_io_ttl": timing.unit_io_ttl,
            "pu_instance_ntp_tolerance": timing.ntp_tolerance
        });
        if !self.is_local() {
            instance["settings"]["pu_instance_federation_publication_interval"] =
                json!(timing.federation_publication_interval);
        }
        let state = self.store().local_counters().await?;
        let image = self
            .store()
            .icon_content(data.icon_uuid)
            .await?
            .map(|v| STANDARD.encode(v.png))
            .unwrap_or_default();
        let stamp =
            DateTime::<Utc>::from_timestamp_millis(self.now()).context("InvalidResponse")?;
        Ok(
            json!({"instance":instance,"time":{"instance_datetime":stamp,"last_successful_start_datetime":data.state.last_successful_start_datetime},
             "state":state,"image_bin":image}),
        )
    }
    pub(super) async fn save_card(
        &self,
        source: &str,
        card: Value,
        ping: Option<f64>,
    ) -> Result<()> {
        self.timing().check_card(&card, self.now())?;
        let image = STANDARD.decode(card["image_bin"].as_str().unwrap())?;
        ensure!(
            image.is_empty() || image.starts_with(b"\x89PNG\r\n\x1a\n"),
            "InvalidResponse"
        );
        ensure!(
            self.store().set_card(source, card, ping).await?,
            "InvalidResponse"
        );
        Ok(())
    }
    pub(super) async fn handle(&self, path: &[String], cmd: Command, body: Value) -> Result<Value> {
        let source = &path[0];
        match cmd {
            Command::GetInstance => {
                self.save_card(source, body, None).await?;
                self.card().await
            }
            Command::ListPeers | Command::ListRepositories => {
                self.pull_page(source, cmd, Page::from_request(body)?).await
            }
            Command::SearchUsers | Command::SearchUnits => {
                self.store()
                    .federation_search(cmd, Search::parse(cmd, body)?)
                    .await
            }
            Command::ListUnitIO => {
                let id = io_uuid(&body)?;
                let (owner, topics) = self.store().federation_ios(id).await?;
                let list = topics
                    .into_iter()
                    .filter_map(|(uuid, name, kind)| {
                        let direction = Direction::from_wire(&kind)?;
                        (!self.0.config.manifests.service_topic(direction, &name))
                            .then(|| json!({"uuid":uuid,"name":name,"type":kind}))
                    })
                    .collect::<Vec<_>>();
                if list.is_empty() {
                    return Ok(json!({"unit_ios":[]}));
                }
                Ok(json!({"owner_key_hash":owner,"unit_ios":list}))
            }
            Command::NegotiateUnitIOLink => {
                self.0
                    .links
                    .get()
                    .context("FederationDisabled")?
                    .negotiate(source, body)
                    .await
            }
            Command::VerifyPeer => {
                ensure!(path.len() > 2, "InvalidFrame");
                let challenge = body["challenge"].as_str().context("InvalidFrame")?;
                ensure!(STANDARD.decode(challenge)?.len() == 32, "InvalidFrame");
                let url = if let Some(address) = body["url"].as_str() {
                    public_address(address)?
                } else {
                    String::new()
                };
                if url.is_empty() {
                    let relays = vec![path[1].clone()];
                    self.store().add_candidate("", source, &relays).await?;
                } else if self.0.config.url.as_deref() != Some(&url) {
                    self.store().add_candidate(&url, source, &[]).await?;
                }
                Ok(
                    json!({"public_key":STANDARD.encode(&self.0.identity.public),"challenge":challenge}),
                )
            }
        }
    }
    pub(crate) async fn search(&self, id: Uuid, command: Command, body: Value) -> Result<Value> {
        if command == Command::ListUnitIO {
            io_uuid(&body)?;
        } else {
            Search::parse(command, body.clone())?;
        }
        let peer = self
            .store()
            .endpoint_by_uuid(id)
            .await?
            .context("PeerTrustRequired")?;
        self.request(peer.hash()?, command.name(), body).await
    }
    async fn recheck_page(&self, who: &str, cmd: Command, rows: &[Value]) -> Result<()> {
        let field = match cmd {
            Command::ListPeers => "instance_key_hash",
            Command::ListRepositories => "repository_url",
            _ => bail!("InvalidRequest"),
        };
        let keys = rows
            .iter()
            .map(|row| {
                row[field]
                    .as_str()
                    .context("SnapshotUnavailable")
                    .map(str::to_owned)
            })
            .collect::<Result<Vec<_>>>()?;
        let current = self
            .store()
            .federation_list(cmd, who, None, Some(&keys))
            .await?;
        ensure!(current == rows, "SnapshotUnavailable");
        Ok(())
    }

    pub(super) async fn pull_page(&self, who: &str, cmd: Command, request: Page) -> Result<Value> {
        let key = (who.to_owned(), cmd.name().to_owned());
        let previous = self.0.snapshots.lock().unwrap().remove(&key);
        let rows = if request.offset == 0 {
            self.store().federation_list(cmd, who, None, None).await?
        } else {
            let snapshot = previous.context("SnapshotUnavailable")?;
            ensure!(
                snapshot.offset == request.offset && snapshot.until > Instant::now(),
                "SnapshotUnavailable"
            );
            snapshot.rows
        };
        let offset = request.offset;
        let (body, next) = page(cmd, &rows, request)?;
        if offset > 0 {
            self.recheck_page(who, cmd, &rows[offset..next]).await?;
        }
        if next < rows.len() {
            self.0.snapshots.lock().unwrap().insert(
                key,
                Snapshot {
                    rows,
                    offset: next,
                    until: Instant::now() + self.timing().deadline(),
                },
            );
        }
        Ok(body)
    }
    pub(super) async fn pull(&self, who: &str, cmd: Command) -> Result<()> {
        let key = (who.to_owned(), cmd.name().to_owned());
        if !self.0.pulls.lock().unwrap().insert(key.clone()) {
            return Ok(());
        }
        let _guard = Traversal(&self.0, key);
        let mut offset = 0;
        let mut total = None;
        loop {
            let body = self
                .request(who, cmd.name(), json!({"limit":50,"offset":offset}))
                .await?;
            let (next, count) = self.ingest(cmd, body, Some((offset, total))).await?;
            if next == count {
                return Ok(());
            }
            offset = next;
            total = Some(count);
        }
    }
    pub(super) async fn publish(&self, who: &str, cmd: Command) -> Result<()> {
        let peers = (cmd == Command::ListPeers)
            .then(|| self.0.peer_updates.lock().unwrap().recent(Instant::now()));
        if peers.as_ref().is_some_and(Vec::is_empty) {
            return Ok(());
        }
        let rows = self
            .store()
            .federation_list(cmd, who, Some(Utc::now()), peers.as_deref())
            .await?;
        let mut offset = 0;
        while offset < rows.len() {
            self.trusted(who).await?;
            let (body, next) = page(cmd, &rows, Page { limit: 50, offset })?;
            if offset > 0 {
                self.recheck_page(who, cmd, &rows[offset..next]).await?;
            }
            self.send(
                who,
                Frame {
                    command: cmd.name().into(),
                    payload: Some(Payload::Push(serde_json::to_vec(&body)?)),
                    ..Default::default()
                },
            )
            .await?;
            offset = next;
        }
        Ok(())
    }
    pub(super) async fn ingest(
        &self,
        cmd: Command,
        body: Value,
        expect: Option<(usize, Option<usize>)>,
    ) -> Result<(usize, usize)> {
        let items = body[cmd.list_field().context("InvalidRequest")?]
            .as_array()
            .context("InvalidResponse")?;
        let count = number(&body, "count")?;
        let page = Page {
            limit: number(&body, "limit")?,
            offset: number(&body, "offset")?,
        };
        let next = page.validate(count, items.len())?;
        if let Some((offset, total)) = expect {
            ensure!(
                page.limit == 50 && page.offset == offset && total.is_none_or(|n| n == count),
                "InvalidResponse"
            );
        }
        if cmd == Command::ListPeers {
            for item in items {
                let Some(hash) = item["instance_key_hash"]
                    .as_str()
                    .filter(|s| fingerprint_valid(s) && *s != self.own())
                else {
                    continue;
                };
                if let Some(url) = item["url"].as_str() {
                    let Ok(url) = public_address(url) else {
                        continue;
                    };
                    if self.0.config.url.as_deref() != Some(&url) {
                        self.store().add_candidate(&url, hash, &[]).await?;
                    }
                } else if let Ok(relays) =
                    serde_json::from_value::<Vec<String>>(item["relay_instance_key_hashes"].clone())
                    && (1..=16).contains(&relays.len())
                    && relays
                        .iter()
                        .all(|v| fingerprint_valid(v) && v != hash && v != self.own())
                {
                    self.store().add_candidate("", hash, &relays).await?;
                }
            }
        } else {
            for item in items {
                let Some(url) = item["repository_url"]
                    .as_str()
                    .filter(|s| s.len() <= 2048 && RepositoryAddress::is_valid(s))
                else {
                    continue;
                };
                let Ok(platform) = serde_json::from_value(item["platform"].clone()) else {
                    continue;
                };
                self.0
                    .imports
                    .try_send(PublicRepository {
                        url: url.into(),
                        platform,
                    })
                    .map_err(|_| anyhow::anyhow!("PeerRateLimitExceeded"))?;
            }
        }
        Ok((next, count))
    }
}
fn io_uuid(body: &Value) -> Result<Uuid> {
    ensure!(
        body.as_object().is_some_and(|o| o.len() == 1),
        "UnitUuidInvalid"
    );
    serde_json::from_value(body["unit_uuid"].clone())
        .map_err(|_| anyhow::anyhow!("UnitUuidInvalid"))
}
