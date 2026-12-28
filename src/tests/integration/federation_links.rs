use anyhow::{Context, Result};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use openssl::{
    pkey::{PKey, Private},
    sign::Signer,
};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Notify;
use uuid::Uuid;

use super::{NoProcessor, TestDatabase};
use crate::entities::{
    devices::topics::{Direction, Visibility},
    federation::links::{Endpoint, LinkStatus, Proposal},
    identity::{Agent, UserAgent, UserRole},
    notifications::ActivityNotice,
};
use crate::interface_adapters::outbound::{
    documents::unit_manifest::UnitManifestRepository, postgres::PostgresStore,
    processor_configuration::PostgresDefinitions, security::signatures::Mldsa87,
};
use crate::interface_adapters::{
    federation::Federation,
    federation_links::{ActiveLinks, IncomingLinks},
    outbound::redis::ProcessorReload,
};
use crate::use_cases::{
    devices::{
        links::{CompareLinkContracts, LinkEndpoints, LinkStore as DeviceLinkStore, RemoveLink},
        unit_io::{ListUnitIos, UnitIoFilter},
        unit_management::ReadSelectedManifest,
    },
    federation::{
        delivery::{
            Delivery, DeliveryState, Destination, Dispatch, InputPublisher, PacketTransport,
        },
        links::{Action, LinkFilter, LinkStore, LinkTransport, Links},
        management::RemovePeer,
        protocol::Timing,
    },
    identity::registration::IdentityEnrollment,
    instances::{PublicationStore, monitoring::InstanceMetricCounts},
    pagination::{Page, PageRequest, SortOrder},
    telemetry::{configuration::ConfigurationRepository, process_message::OutgoingMessage},
};

struct Transport {
    own: String,
    requests: Mutex<Vec<Value>>,
    packets: Mutex<Vec<Value>>,
    ready: Notify,
    signing: PKey<Private>,
    replies: Mutex<VecDeque<Result<Value, &'static str>>>,
    sends: Mutex<VecDeque<Attempt>>,
    clock: AtomicI64,
    ttl: AtomicI64,
}

enum Attempt {
    Fail(&'static str),
    AdvanceTo(i64),
}

fn signature(key: &PKey<Private>, bytes: &[u8]) -> Result<String> {
    Ok(STANDARD.encode(Signer::new_without_digest(key)?.sign_oneshot_to_vec(bytes)?))
}

impl LinkTransport for Transport {
    fn fingerprint(&self) -> &str {
        &self.own
    }
    async fn request(&self, target: &str, body: Value) -> Result<Value> {
        assert_ne!(target, self.own);
        let status = if body["stage"] == "Proposal" {
            "Pending"
        } else {
            "Active"
        };
        self.requests.lock().unwrap().push(body);
        if let Some(result) = self.replies.lock().unwrap().pop_front() {
            return result.map_err(|error| anyhow::anyhow!(error));
        }
        Ok(json!({"status":status}))
    }
}

impl PacketTransport for Transport {
    fn timing(&self) -> Timing {
        Timing {
            enabled: true,
            grpc_timeout: 5.0,
            unit_io_ttl: self.ttl.load(Ordering::Relaxed) as f64,
            ntp_tolerance: 1.0,
            federation_publication_interval: 28800.0,
        }
    }
    fn now(&self) -> i64 {
        self.clock.load(Ordering::Relaxed)
    }
    async fn path(&self, target: &str, avoid: Option<&[String]>) -> Result<Vec<String>> {
        let relay = if avoid.is_some() { "d" } else { "c" };
        Ok(vec![self.own.clone(), relay.repeat(64), target.into()])
    }
    async fn send_packet(&self, packet: Value) -> Result<()> {
        let mut packets = self.packets.lock().unwrap();
        packets.push(packet);
        if packets.last().unwrap()["signed_bytes"]["type"] == "Data" {
            match self.sends.lock().unwrap().pop_front() {
                Some(Attempt::Fail(error)) => anyhow::bail!(error),
                Some(Attempt::AdvanceTo(now)) => self.clock.store(now, Ordering::Relaxed),
                None => {}
            }
        }
        self.ready.notify_one();
        Ok(())
    }
    fn sign(&self, data: &[u8]) -> Result<String> {
        signature(&self.signing, data)
    }
}

#[derive(Default)]
struct Broker(Mutex<Vec<OutgoingMessage>>);
impl InputPublisher for Broker {
    async fn publish(&self, message: OutgoingMessage) -> Result<()> {
        self.0.lock().unwrap().push(message);
        Ok(())
    }
}

type Schemas = CompareLinkContracts<
    PostgresStore,
    PostgresStore,
    Arc<UnitManifestRepository>,
    PostgresDefinitions,
>;
type Service = Links<PostgresStore, Transport, Mldsa87, Schemas, NoProcessor>;

const LINK_MANIFEST: &str = r#"
contract_version: v1
search: {name: link-fixture, type: sensor, description: Test signed links, platforms: [linux]}
input:
  power: {type: bool}
output:
  signal: {type: bool}
"#;

fn schemas(db: &TestDatabase) -> Result<Arc<Schemas>> {
    Ok(Arc::new(CompareLinkContracts {
        store: db.store.clone(),
        selected: ReadSelectedManifest {
            tags: db.store.clone(),
            documents: Arc::new(UnitManifestRepository::new()?),
        },
        definitions: PostgresDefinitions::new(db.store.clone())?,
    }))
}

fn service(db: &TestDatabase, own: &str) -> Result<Arc<Service>> {
    Ok(Arc::new(Links {
        store: db.store.clone(),
        signatures: Mldsa87,
        transport: Transport {
            own: own.to_owned(),
            requests: Mutex::default(),
            packets: Mutex::default(),
            ready: Notify::new(),
            signing: TestDatabase::key()?,
            replies: Mutex::default(),
            sends: Mutex::default(),
            clock: AtomicI64::new(1000),
            ttl: AtomicI64::new(20),
        },
        schemas: schemas(db)?,
        notifier: NoProcessor,
    }))
}

struct LinkFixture {
    db: TestDatabase,
    source: Arc<Service>,
    target: Arc<Service>,
    author: Agent,
    recipient: Agent,
    out_key: PKey<Private>,
    in_key: PKey<Private>,
    output_uuid: Uuid,
    input: Endpoint,
}

async fn fixture(internal: bool) -> Result<LinkFixture> {
    let db = TestDatabase::new().await?;
    let out_key = TestDatabase::key()?;
    let in_key = TestDatabase::key()?;
    let author = db.register(&out_key).await?;
    let recipient = db.register(&in_key).await?;
    let user = |uuid| {
        Agent::User(UserAgent {
            uuid,
            role: UserRole::User,
        })
    };
    let repo = db.local_repo(author.uuid).await?;
    let out_unit = db
        .local_unit(author.uuid, repo, "sensor", Visibility::Public)
        .await?;
    let in_unit = db
        .local_unit(recipient.uuid, repo, "lamp", Visibility::Public)
        .await?;
    db.repository_tag(repo, "fixture", LINK_MANIFEST, &[])
        .await?;
    let output_uuid = db
        .local_io(out_unit, "signal", Direction::Output, Visibility::Public, 0)
        .await?;
    let input_id = db
        .local_io(in_unit, "power", Direction::Input, Visibility::Public, 0)
        .await?;
    let a = "a".repeat(64);
    let b = if internal { a.clone() } else { "b".repeat(64) };
    sqlx::query(
        "UPDATE instance_settings SET pu_ff_notification_enable=true,pu_ff_federation_enable=$1",
    )
    .bind(!internal)
    .execute(&db.sql)
    .await?;
    if !internal {
        for hash in [&a, &b] {
            sqlx::query("INSERT INTO peers(uuid,url,trust_status,consecutive_success_count,create_datetime,instance_key_hash)
                VALUES(gen_random_uuid(),'','Trust',0,now(),$1)").bind(hash).execute(&db.sql).await?;
        }
    }
    let source = service(&db, &a)?;
    let target = service(&db, &b)?;
    let author = user(author.uuid);
    let input = Endpoint {
        instance_key_hash: b.clone(),
        unit_uuid: in_unit,
        unit_io_uuid: input_id,
        owner_key_hash: if internal {
            String::new()
        } else {
            recipient.hash_public_key.clone()
        },
    };
    Ok(LinkFixture {
        db,
        source,
        target,
        author,
        recipient: user(recipient.uuid),
        out_key,
        in_key,
        output_uuid,
        input,
    })
}

impl LinkFixture {
    async fn prepare(&self) -> Result<String> {
        let body = self
            .source
            .execute(
                &self.author,
                Action::Prepare {
                    output_uuid: self.output_uuid,
                    input: self.input.clone(),
                },
            )
            .await?;
        Ok(body["payload"].as_str().context("missing payload")?.into())
    }

    fn offer(&self, payload: &str) -> Result<Action> {
        Ok(Action::Propose {
            payload: payload.into(),
            signature: signature(&self.out_key, payload.as_bytes())?,
        })
    }

    async fn request(&self, payload: &str) -> Result<Value> {
        self.source
            .execute(&self.author, self.offer(payload)?)
            .await?;
        self.source
            .transport
            .requests
            .lock()
            .unwrap()
            .pop()
            .context("missing Proposal")
    }

    async fn activate(&self) -> Result<Uuid> {
        let payload = self.prepare().await?;
        let proposal = Proposal::parse(&payload)?.proposal_uuid;
        let request = self.request(&payload).await?;
        let source = self.source.transport.fingerprint();
        let target = self.target.transport.fingerprint();
        self.target.negotiate(source, request).await?;
        let incoming = self
            .db
            .store
            .proposal(source, proposal)
            .await?
            .context("missing incoming link")?;
        self.target
            .execute(
                &self.recipient,
                Action::Accept {
                    uuid: incoming.uuid,
                    signature: signature(&self.in_key, payload.as_bytes())?,
                },
            )
            .await?;
        let contract = self
            .target
            .transport
            .requests
            .lock()
            .unwrap()
            .pop()
            .context("missing Contract")?;
        assert_eq!(
            self.source.negotiate(target, contract).await?["status"],
            "Active"
        );
        Ok(proposal)
    }

    fn packet(&self, id: Uuid) -> Value {
        json!({
            "type":"Data", "protocol_version":"V1", "message_uuid":Uuid::new_v4(),
            "proposal_uuid":id, "issued_at":1000, "expires_at":21000, "value":true,
            "route":[self.source.transport.fingerprint(),self.target.transport.fingerprint()]
        })
    }

    fn dispatch(&self, id: Uuid) -> Dispatch {
        Dispatch {
            output: self.output_uuid,
            destination: Destination {
                peer: self.input.instance_key_hash.clone(),
                proposal: id,
                input: self.input.unit_io_uuid,
            },
            value: json!(true),
            queued_at: Instant::now(),
        }
    }

    async fn delivery_error(&self, id: Uuid) -> Result<Option<String>> {
        Ok(self
            .db
            .store
            .proposal(&self.input.instance_key_hash, id)
            .await?
            .context("missing outgoing link")?
            .last_delivery_error)
    }
}

async fn assert_deleted(db: &TestDatabase, proposal: Uuid, expected: i64) -> Result<()> {
    let deleted: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM links WHERE proposal_uuid=$1 AND status='Deleted'",
    )
    .bind(proposal)
    .fetch_one(&db.sql)
    .await?;
    assert_eq!(deleted, expected);
    let rows = db.store.rows().await?;
    assert!(rows.links.is_empty() && rows.external.is_empty());
    assert_eq!(db.store.public_metrics().await?.link_count, 0);
    assert_eq!(db.store.total_metrics().await?.link_count, 0);
    let counts = db.store.local_counters().await?;
    assert_eq!(counts["internal_link_count"], 0);
    assert_eq!(counts["external_link_count"], 0);
    Ok(())
}

async fn signed_links(internal: bool) -> Result<()> {
    let LinkFixture {
        db,
        source,
        target,
        author,
        recipient: recipient_agent,
        out_key,
        in_key,
        output_uuid,
        input,
    } = fixture(internal).await?;
    let a = source.transport.own.clone();
    let b = target.transport.own.clone();
    let input_id = input.unit_io_uuid;
    let prepare = || Action::Prepare {
        output_uuid,
        input: input.clone(),
    };
    assert!(source.execute(&recipient_agent, prepare()).await.is_err());
    let body = source.execute(&author, prepare()).await?;
    let payload = body["payload"].as_str().context("missing payload")?;
    let proposal = Proposal::parse(payload)?;
    assert_eq!(
        proposal.input.owner_key_hash,
        Mldsa87
            .canonical_key(&STANDARD.encode(in_key.raw_public_key()?))?
            .digest
    );
    let proof = signature(&out_key, payload.as_bytes())?;
    let propose = || Action::Propose {
        payload: payload.into(),
        signature: proof.clone(),
    };
    let pending = source.execute(&author, propose()).await?;
    assert_eq!(pending["status"], "Pending");
    assert_eq!(pending["direction"], "Output");
    assert_eq!(
        pending["type"],
        if internal { "Internal" } else { "External" }
    );
    assert_eq!(source.execute(&author, propose()).await?, pending);
    assert_eq!(
        source.transport.requests.lock().unwrap().len(),
        usize::from(!internal)
    );
    let request = if internal {
        Value::Null
    } else {
        let request = source.transport.requests.lock().unwrap().pop().unwrap();
        for _ in 0..2 {
            assert_eq!(
                target.negotiate(&a, request.clone()).await?["status"],
                "Pending"
            );
        }
        request
    };
    let rows = db.store.rows().await?;
    assert!(rows.links.is_empty() && rows.external.is_empty());
    let page = target
        .list(
            &recipient_agent,
            LinkFilter {
                external: Some(!internal),
                status: Some(LinkStatus::Pending),
                unit_io_uuid: Some(input_id),
                search_string: Some(" AMp ".into()),
            },
            Page {
                offset: 0,
                limit: 10,
            },
        )
        .await?;
    assert_eq!(page.total_count, 1);
    let card = serde_json::to_value(&page.items[0])?;
    assert_eq!(card["direction"], "Input");
    assert_eq!(card["payload"], payload);
    assert_eq!(card["input_unit_name"], "lamp");
    assert_eq!(card["input_topic_name"], "power");
    assert_eq!(
        card["output_unit_name"].as_str(),
        internal.then_some("sensor")
    );
    assert_eq!(
        card["output_topic_name"].as_str(),
        internal.then_some("signal")
    );
    let matching = source
        .list(
            &author,
            LinkFilter {
                search_string: Some("lamp".into()),
                ..Default::default()
            },
            Page {
                limit: 1,
                offset: 0,
            },
        )
        .await?;
    assert_eq!(matching.total_count, i64::from(internal));
    let uuid = serde_json::from_value(card["uuid"].clone())?;
    let accept = |signature| Action::Accept { uuid, signature };
    assert!(
        target
            .execute(&recipient_agent, accept(proof.clone()))
            .await
            .is_err()
    );
    let input_proof = signature(&in_key, payload.as_bytes())?;
    let accepted = target
        .execute(&recipient_agent, accept(input_proof.clone()))
        .await?;
    assert_eq!(accepted["status"], "Active");
    assert_eq!(
        target
            .execute(&recipient_agent, accept(input_proof))
            .await?,
        accepted
    );
    assert_eq!(
        target.transport.requests.lock().unwrap().len(),
        usize::from(!internal)
    );
    if internal {
        assert!(target.transport.requests.lock().unwrap().is_empty());
        assert_eq!(db.store.rows().await?.links.len(), 1);
    } else {
        let contract = target.transport.requests.lock().unwrap().pop().unwrap();
        for _ in 0..2 {
            assert_eq!(
                source.negotiate(&b, contract.clone()).await?["status"],
                "Active"
            );
        }
        assert_eq!(db.store.rows().await?.external.len(), 1);
        assert_eq!(
            target.negotiate(&a, request.clone()).await?["status"],
            "Active"
        );
    }
    assert_eq!(
        source.execute(&author, propose()).await?["status"],
        "Active"
    );
    assert!(source.transport.requests.lock().unwrap().is_empty());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM notifications WHERE type=$1")
        .bind(ActivityNotice::FederationLink.as_wire())
        .fetch_one(&db.sql)
        .await?;
    assert_eq!(count, 2);
    if internal {
        target
            .execute(&recipient_agent, Action::Delete(uuid))
            .await?;
        assert!(source.execute(&author, propose()).await.is_err());
        assert_deleted(&db, proposal.proposal_uuid, 1).await?;
        let endpoints = LinkEndpoints {
            output_uuid,
            input_uuid: input_id,
        };
        assert!(db.store.find_link(endpoints).await?.is_none());
        assert!(!db.store.contains_link(endpoints).await?);
        let inputs = ListUnitIos {
            units: db.store.clone(),
            reserved_inputs: Arc::from([]),
        }
        .execute(
            &author,
            UnitIoFilter {
                uuids: vec![],
                unit_uuid: None,
                output_uuid: Some(output_uuid),
                dashboard_source: false,
                search: String::new(),
                directions: vec![Direction::Input.as_wire().to_owned()],
                order: SortOrder::Ascending,
            },
            PageRequest::default(),
            1,
        )
        .await?;
        assert_eq!(inputs.total_count, 0);
        let fresh = source.execute(&author, prepare()).await?;
        let payload = fresh["payload"].as_str().context("missing payload")?;
        let new_id = Proposal::parse(payload)?.proposal_uuid;
        assert_ne!(new_id, proposal.proposal_uuid);
        source
            .execute(
                &author,
                Action::Propose {
                    payload: payload.into(),
                    signature: signature(&out_key, payload.as_bytes())?,
                },
            )
            .await?;
        let page = target
            .list(
                &recipient_agent,
                LinkFilter::default(),
                Page {
                    offset: 0,
                    limit: 1,
                },
            )
            .await?;
        assert_eq!(page.total_count, 1);
        assert_eq!(
            serde_json::to_value(&page.items[0])?["proposal_uuid"],
            new_id.to_string()
        );
        RemoveLink {
            store: db.store.clone(),
            notifier: NoProcessor,
        }
        .execute(&author, endpoints)
        .await?;
        assert_deleted(&db, new_id, 1).await?;
        return Ok(());
    }

    let delivery = Delivery {
        links: target.clone(),
        publisher: Broker::default(),
        state: DeliveryState::default(),
    };
    let outgoing = Delivery {
        links: source.clone(),
        publisher: Broker::default(),
        state: DeliveryState::default(),
    };
    let (output, destination) = db
        .store
        .rows()
        .await?
        .external
        .pop()
        .context("missing route")?;
    source
        .transport
        .sends
        .lock()
        .unwrap()
        .push_back(Attempt::Fail("StreamClosed"));
    let dispatch = Dispatch {
        output,
        destination: destination.clone(),
        value: json!(true),
        queued_at: Instant::now(),
    };
    let exchange = async {
        source.transport.ready.notified().await;
        let mut frames = source.transport.packets.lock().unwrap().clone();
        assert_eq!(frames.len(), 2);
        let mut first = frames.remove(0);
        let second = frames.remove(0);
        assert!(first["signature"].is_string() && first["signature"] != second["signature"]);
        let first = &mut first["signed_bytes"];
        let packet = &second["signed_bytes"];
        assert_eq!(first["route"], json!([a, "c".repeat(64), b]));
        assert_eq!(packet["route"], json!([a, "d".repeat(64), b]));
        delivery.receive_verified(first.clone()).await?;
        let gateway = "c".repeat(64);
        delivery.state.cancel_peer(&gateway);
        outgoing.state.cancel_peer(&gateway);
        let stale_ack = target.transport.packets.lock().unwrap()[0]["signed_bytes"].clone();
        assert!(outgoing.receive_verified(stale_ack).await.is_err());
        first["route"][1] = json!("d".repeat(64));
        assert_eq!(first, packet);
        delivery.receive_verified(packet.clone()).await?;
        let mut ack = target.transport.packets.lock().unwrap()[1]["signed_bytes"].clone();
        ack["proposal_uuid"] = json!(Uuid::new_v4());
        assert!(outgoing.receive_verified(ack.clone()).await.is_err());
        ack["proposal_uuid"] = json!(proposal.proposal_uuid);
        let mut too_late = ack.clone();
        too_late["issued_at"] = packet["expires_at"].clone();
        too_late["expires_at"] = json!(packet["expires_at"].as_i64().unwrap() + 1);
        assert!(outgoing.receive_verified(too_late).await.is_err());
        outgoing.receive_verified(ack).await?;
        Ok::<_, anyhow::Error>(packet.clone())
    };
    let (_, packet) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(outgoing.dispatch(dispatch), exchange)
    })
    .await??;
    let cancel_only_gateway = async {
        source.transport.ready.notified().await;
        outgoing.state.cancel_peer(&"c".repeat(64));
        Ok::<(), anyhow::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::try_join!(
            outgoing.dispatch(Dispatch {
                output,
                destination,
                value: json!(false),
                queued_at: Instant::now(),
            }),
            cancel_only_gateway
        )
    })
    .await??;
    assert_eq!(source.transport.packets.lock().unwrap().len(), 3);
    let source_link = db
        .store
        .proposal(&b, proposal.proposal_uuid)
        .await?
        .context("missing contract")?;
    assert_eq!(
        source_link.last_delivery_error.as_deref(),
        Some("RouteUnavailable")
    );
    let owner = Agent::User(UserAgent {
        uuid: source_link.creator_uuid,
        role: UserRole::Owner,
    });
    let routes = ["c".repeat(64), "d".repeat(64)];
    let gateways = [Uuid::new_v4(), Uuid::new_v4()];
    for (uuid, hash) in gateways.iter().zip(&routes) {
        sqlx::query("INSERT INTO peers(uuid,url,trust_status,consecutive_success_count,create_datetime,instance_key_hash)
            VALUES($1,$2,'Trust',0,now(),$3)")
            .bind(uuid).bind(format!("https://{uuid}.test")).bind(hash).execute(&db.sql).await?;
    }
    sqlx::query("UPDATE peers SET relay_instance_key_hashes=$1 WHERE instance_key_hash=$2")
        .bind(routes.as_slice())
        .bind(&b)
        .execute(&db.sql)
        .await?;
    let remove = RemovePeer(db.store.clone());
    assert!(remove.execute(&author, gateways[0]).await.is_err());
    remove.execute(&owner, gateways[0]).await?;
    assert!(
        db.store
            .proposal(&b, proposal.proposal_uuid)
            .await?
            .is_some()
    );
    remove.execute(&owner, gateways[1]).await?;
    assert!(
        db.store
            .proposal(&b, proposal.proposal_uuid)
            .await?
            .is_none()
    );
    assert!(db.store.peer_allowed(&b).await?);
    assert!(
        db.store
            .proposal(&a, proposal.proposal_uuid)
            .await?
            .is_some()
    );
    assert!(source.execute(&author, propose()).await.is_err());
    let mut changed = packet.clone();
    changed["value"] = json!(false);
    assert!(delivery.receive_verified(changed).await.is_err());
    target
        .execute(&recipient_agent, Action::Delete(uuid))
        .await?;
    assert_deleted(&db, proposal.proposal_uuid, 2).await?;
    delivery.receive_verified(packet).await?;
    assert!(target.negotiate(&a, request).await.is_err());
    let broker = delivery.publisher.0.lock().unwrap();
    assert_eq!(broker.len(), 1);
    assert_eq!(broker[0].wire, "true");
    assert_eq!(broker[0].unit_io_uuid, input_id);
    assert_eq!(broker[0].qos, 1);
    let sent = target.transport.packets.lock().unwrap();
    assert_eq!(sent.len(), 3);
    for (packet, status) in sent.iter().zip(["Success", "Success", "LinkDeleted"]) {
        assert_eq!(packet["signed_bytes"]["type"], "Ack");
        assert_eq!(packet["signed_bytes"]["status"], status);
        assert_eq!(packet["signed_bytes"]["route"][0], b);
        assert!(packet["signature"].is_string());
    }
    Ok(())
}

fn network_links(db: &TestDatabase, node: &Federation) -> Result<Arc<ActiveLinks<Broker>>> {
    let service = Arc::new(Delivery {
        links: Arc::new(Links {
            store: db.store.clone(),
            transport: node.clone(),
            signatures: Mldsa87,
            schemas: schemas(db)?,
            notifier: ProcessorReload::new(&db.redis)?,
        }),
        publisher: Broker::default(),
        state: DeliveryState::default(),
    });
    node.install_links(Arc::new(IncomingLinks(Arc::downgrade(&service))));
    Ok(service)
}

pub(super) async fn across_gateway(
    a: &TestDatabase,
    source: &Federation,
    c: &TestDatabase,
    target: &Federation,
    repo: Uuid,
) -> Result<()> {
    let sending = network_links(a, source)?;
    let receiving = network_links(c, target)?;
    let out_key = TestDatabase::key()?;
    let in_key = TestDatabase::key()?;
    let author = a.register(&out_key).await?;
    let recipient = c.register(&in_key).await?;
    let out_repo = a.local_repo(author.uuid).await?;
    let out_unit = a
        .local_unit(author.uuid, out_repo, "source", Visibility::Private)
        .await?;
    let in_unit = c
        .local_unit(recipient.uuid, repo, "lamp", Visibility::Private)
        .await?;
    a.repository_tag(out_repo, "fixture", LINK_MANIFEST, &[])
        .await?;
    c.repository_tag(repo, "fixture", LINK_MANIFEST, &[])
        .await?;
    let output_uuid = a
        .local_io(
            out_unit,
            "signal",
            Direction::Output,
            Visibility::Private,
            0,
        )
        .await?;
    let input_id = c
        .local_io(in_unit, "power", Direction::Input, Visibility::Private, 0)
        .await?;
    let input = Endpoint {
        instance_key_hash: target.fingerprint().to_owned(),
        unit_uuid: in_unit,
        unit_io_uuid: input_id,
        owner_key_hash: recipient.hash_public_key,
    };
    let author = Agent::User(UserAgent {
        uuid: author.uuid,
        role: UserRole::User,
    });
    let recipient = Agent::User(UserAgent {
        uuid: recipient.uuid,
        role: UserRole::User,
    });
    let draft = sending
        .links
        .execute(&author, Action::Prepare { output_uuid, input })
        .await?;
    let payload = draft["payload"].as_str().context("missing payload")?;
    let id = Proposal::parse(payload)?.proposal_uuid;
    let pending = sending
        .links
        .execute(
            &author,
            Action::Propose {
                payload: payload.into(),
                signature: signature(&out_key, payload.as_bytes())?,
            },
        )
        .await?;
    assert_eq!(pending["status"], "Pending");
    let received = c
        .store
        .proposal(source.fingerprint(), id)
        .await?
        .context("missing signed proposal")?;
    assert_eq!(received.contract.payload, payload);
    receiving
        .links
        .execute(
            &recipient,
            Action::Accept {
                uuid: received.uuid,
                signature: signature(&in_key, payload.as_bytes())?,
            },
        )
        .await?;
    let active = a
        .store
        .proposal(target.fingerprint(), id)
        .await?
        .context("missing signed contract")?;
    assert_eq!(active.status, LinkStatus::Active);
    a.store
        .delivery_result(active.uuid, Some("RouteUnavailable"))
        .await?;
    let (output, destination) = a
        .store
        .rows()
        .await?
        .external
        .pop()
        .context("missing route")?;
    tokio::time::timeout(
        Duration::from_secs(8),
        sending.dispatch(Dispatch {
            output,
            destination,
            value: json!(true),
            queued_at: Instant::now(),
        }),
    )
    .await??;
    let delivered = a
        .store
        .proposal(target.fingerprint(), id)
        .await?
        .context("lost contract")?;
    assert_eq!(delivered.last_delivery_error, None);
    let broker = receiving.publisher.0.lock().unwrap();
    assert_eq!(broker.len(), 1);
    assert_eq!(broker[0].wire, "true");
    assert_eq!(broker[0].qos, 1);
    assert_eq!(broker[0].unit_io_uuid, input_id);
    Ok(())
}

async fn federation_proposals_validate_owners_endpoints_signatures_and_compatibility() -> Result<()>
{
    let f = fixture(false).await?;
    let a = f.source.transport.fingerprint();
    let b = f.target.transport.fingerprint();
    let payload = f.prepare().await?;
    let proposal = Proposal::parse(&payload)?;
    let wrong = Action::Propose {
        payload: payload.clone(),
        signature: signature(&f.in_key, payload.as_bytes())?,
    };
    assert_eq!(
        f.source
            .execute(&f.author, wrong)
            .await
            .unwrap_err()
            .to_string(),
        "InvalidSignature"
    );
    let mut changed = proposal.clone();
    changed.output.unit_uuid = Uuid::new_v4();
    let revoked = f.offer(&serde_json::to_string(&changed)?)?;
    assert_eq!(
        f.source
            .execute(&f.author, revoked)
            .await
            .unwrap_err()
            .to_string(),
        "OwnerVerificationFailed"
    );
    assert!(f.source.transport.requests.lock().unwrap().is_empty());
    let request = f.request(&payload).await?;
    for (field, value, code) in [
        ("output_signature", json!("bad"), "InvalidSignature"),
        (
            "output_public_key",
            json!(STANDARD.encode(f.in_key.raw_public_key()?)),
            "OwnerVerificationFailed",
        ),
        ("input_signature", json!("bad"), "ProposalConflict"),
        ("payload", json!(format!("{payload} ")), "InvalidSignature"),
    ] {
        let mut bad = request.clone();
        bad["contract"][field] = value;
        assert_eq!(
            f.target.negotiate(a, bad).await.unwrap_err().to_string(),
            code
        );
    }
    let mut misplaced = request.clone();
    let mut wrong_input = proposal.clone();
    wrong_input.input.owner_key_hash = proposal.output.owner_key_hash.clone();
    let text = serde_json::to_string(&wrong_input)?;
    misplaced["contract"]["output_signature"] = json!(signature(&f.out_key, text.as_bytes())?);
    misplaced["contract"]["payload"] = json!(text);
    assert_eq!(
        f.target
            .negotiate(a, misplaced)
            .await
            .unwrap_err()
            .to_string(),
        "OwnerVerificationFailed"
    );
    let mut bad_schema = request.clone();
    bad_schema["output_declaration"]["type"] = json!("string");
    assert_eq!(
        f.target
            .negotiate(a, bad_schema)
            .await
            .unwrap_err()
            .to_string(),
        "UnitYamlIncompatible"
    );
    let mut unknown = request.clone();
    let mut missing = proposal.clone();
    missing.output.owner_key_hash = "e".repeat(64);
    unknown["contract"]["payload"] = json!(serde_json::to_string(&missing)?);
    unknown["contract"]
        .as_object_mut()
        .unwrap()
        .remove("output_public_key");
    assert_eq!(
        f.target
            .negotiate(a, unknown)
            .await
            .unwrap_err()
            .to_string(),
        "OwnerKeyRequired"
    );
    assert!(
        f.db.store
            .proposal(a, proposal.proposal_uuid)
            .await?
            .is_none()
    );
    let outsider = Agent::User(UserAgent {
        uuid: Uuid::new_v4(),
        role: UserRole::Owner,
    });
    let card =
        f.db.store
            .proposal(b, proposal.proposal_uuid)
            .await?
            .unwrap();
    assert!(
        f.source
            .execute(&outsider, Action::Delete(card.uuid))
            .await
            .is_err()
    );
    assert!(
        f.source
            .execute(&outsider, Action::Send(card.uuid))
            .await
            .is_err()
    );
    let listed = f
        .source
        .list(
            &outsider,
            LinkFilter::default(),
            Page {
                limit: 50,
                offset: 0,
            },
        )
        .await?;
    assert_eq!(listed.total_count, 0);
    assert!(listed.items.is_empty());
    let (left, right) = tokio::try_join!(
        f.target.negotiate(a, request.clone()),
        f.target.negotiate(a, request.clone())
    )?;
    assert_eq!(left, right);
    let mut conflict = request;
    let alternate = format!("{payload} ");
    conflict["contract"]["payload"] = json!(alternate);
    conflict["contract"]["output_signature"] = json!(signature(&f.out_key, alternate.as_bytes())?);
    assert_eq!(
        f.target
            .negotiate(a, conflict)
            .await
            .unwrap_err()
            .to_string(),
        "ProposalConflict"
    );
    let incoming =
        f.db.store
            .proposal(a, proposal.proposal_uuid)
            .await?
            .unwrap();
    let proof = signature(&f.in_key, payload.as_bytes())?;
    let accept = || Action::Accept {
        uuid: incoming.uuid,
        signature: proof.clone(),
    };
    assert!(f.target.execute(&outsider, accept()).await.is_err());
    assert!(f.target.execute(&f.author, accept()).await.is_err());
    let (first, second) = tokio::try_join!(
        f.target.execute(&f.recipient, accept()),
        f.target.execute(&f.recipient, accept())
    )?;
    assert_eq!(first, second);
    let contract = {
        let mut sent = f.target.transport.requests.lock().unwrap();
        assert_eq!(sent.len(), 1);
        sent.pop().unwrap()
    };
    for (field, value, code) in [
        ("proposal_uuid", json!(Uuid::new_v4()), "ProposalNotFound"),
        ("input_signature", json!("invalid"), "InvalidSignature"),
        (
            "input_public_key",
            json!(STANDARD.encode(f.out_key.raw_public_key()?)),
            "OwnerVerificationFailed",
        ),
    ] {
        let mut bad = contract.clone();
        bad[field] = value;
        assert_eq!(
            f.source.negotiate(b, bad).await.unwrap_err().to_string(),
            code
        );
    }
    assert_eq!(
        f.db.store
            .proposal(b, proposal.proposal_uuid)
            .await?
            .unwrap()
            .status,
        LinkStatus::Pending
    );
    let (first, second) = tokio::try_join!(
        f.source.negotiate(b, contract.clone()),
        f.source.negotiate(b, contract)
    )?;
    assert_eq!(first, second);
    assert_eq!(first["status"], "Active");
    let notices: i64 = sqlx::query_scalar("SELECT count(*) FROM notifications WHERE type=$1")
        .bind(ActivityNotice::FederationLink.as_wire())
        .fetch_one(&f.db.sql)
        .await?;
    assert_eq!(notices, 2);
    Ok(())
}

async fn federation_offer_timeout_preserves_pending_until_rejected_or_deleted() -> Result<()> {
    let f = fixture(false).await?;
    let payload = f.prepare().await?;
    let id = Proposal::parse(&payload)?.proposal_uuid;
    let b = f.target.transport.fingerprint();
    f.source.transport.replies.lock().unwrap().extend([
        Err("RequestTimeout"),
        Ok(json!({"status":"Active"})),
        Err("UnitYamlIncompatible"),
    ]);
    let error = f
        .source
        .execute(&f.author, f.offer(&payload)?)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "RequestTimeout");
    let link = f.db.store.proposal(b, id).await?.unwrap();
    assert_eq!(link.status, LinkStatus::Pending);
    let retry = || Action::Send(link.uuid);
    let card = f.source.execute(&f.author, retry()).await?;
    assert_eq!(card["status"], "Pending");
    assert!(card.get("input_signature").is_none());
    assert_eq!(
        f.source
            .execute(&f.author, retry())
            .await
            .unwrap_err()
            .to_string(),
        "UnitYamlIncompatible"
    );
    assert!(f.db.store.proposal(b, id).await?.is_none());
    assert_eq!(
        f.source
            .execute(&f.author, retry())
            .await
            .unwrap_err()
            .to_string(),
        "ProposalNotFound"
    );
    assert!(
        f.source
            .execute(&f.author, f.offer(&payload)?)
            .await
            .is_err()
    );
    let next = f.activate().await?;
    assert_ne!(id, next);
    Ok(())
}

async fn federation_known_owner_key_is_omitted_and_retried_only_once_per_side() -> Result<()> {
    let mut f = fixture(false).await?;
    let first = f.activate().await?;
    let a = f.source.transport.fingerprint();
    let b = f.target.transport.fingerprint();
    let (creator, repo): (Uuid, Uuid) =
        sqlx::query_as("SELECT creator_uuid,repo_uuid FROM units WHERE uuid=$1")
            .bind(f.input.unit_uuid)
            .fetch_one(&f.db.sql)
            .await?;
    f.input.unit_uuid =
        f.db.local_unit(creator, repo, "second-lamp", Visibility::Private)
            .await?;
    f.input.unit_io_uuid =
        f.db.local_io(
            f.input.unit_uuid,
            "power",
            Direction::Input,
            Visibility::Private,
            1,
        )
        .await?;
    let payload = f.prepare().await?;
    let id = Proposal::parse(&payload)?.proposal_uuid;
    assert_ne!(id, first);
    f.source
        .transport
        .replies
        .lock()
        .unwrap()
        .extend([Err("OwnerKeyRequired"), Err("OwnerKeyRequired")]);
    let failed = f
        .source
        .execute(&f.author, f.offer(&payload)?)
        .await
        .unwrap_err();
    assert_eq!(failed.to_string(), "OwnerKeyRequired");
    let mut sent = std::mem::take(&mut *f.source.transport.requests.lock().unwrap());
    assert_eq!(sent.len(), 2);
    let mut complete = sent.pop().unwrap();
    let compact = sent.pop().unwrap();
    assert_eq!(
        complete["contract"]["output_public_key"],
        STANDARD.encode(f.out_key.raw_public_key()?)
    );
    complete["contract"]
        .as_object_mut()
        .unwrap()
        .remove("output_public_key");
    assert_eq!(complete, compact);
    let pending = f.db.store.proposal(b, id).await?.unwrap();
    assert_eq!(pending.status, LinkStatus::Pending);
    f.source
        .execute(&f.author, Action::Send(pending.uuid))
        .await?;
    let manual = f.source.transport.requests.lock().unwrap().pop().unwrap();
    assert_eq!(manual, compact);
    assert_eq!(f.target.negotiate(a, manual).await?["status"], "Pending");
    let received = f.db.store.proposal(a, id).await?.unwrap();
    assert_eq!(
        received.contract.output_public_key,
        pending.contract.output_public_key
    );
    f.target
        .transport
        .replies
        .lock()
        .unwrap()
        .push_back(Err("OwnerKeyRequired"));
    f.target
        .execute(
            &f.recipient,
            Action::Accept {
                uuid: received.uuid,
                signature: signature(&f.in_key, payload.as_bytes())?,
            },
        )
        .await?;
    let mut sent = std::mem::take(&mut *f.target.transport.requests.lock().unwrap());
    assert_eq!(sent.len(), 2);
    let mut complete = sent.pop().unwrap();
    let compact = sent.pop().unwrap();
    assert_eq!(
        complete["input_public_key"],
        STANDARD.encode(f.in_key.raw_public_key()?)
    );
    complete.as_object_mut().unwrap().remove("input_public_key");
    assert_eq!(complete, compact);
    assert_eq!(f.source.negotiate(b, compact).await?["status"], "Active");
    let listed = f
        .source
        .list(
            &f.author,
            LinkFilter {
                external: Some(true),
                status: Some(LinkStatus::Active),
                unit_io_uuid: Some(f.output_uuid),
                search_string: Some("SenS".into()),
            },
            Page {
                limit: 1,
                offset: 1,
            },
        )
        .await?;
    assert_eq!(listed.total_count, 2);
    assert_eq!(listed.items.len(), 1);
    let card = serde_json::to_value(&listed.items[0])?;
    assert_eq!(card["output_unit_name"], "sensor");
    assert_eq!(card["output_topic_name"], "signal");
    assert_eq!(card.get("input_unit_name"), Some(&Value::Null));
    assert_eq!(card.get("input_topic_name"), Some(&Value::Null));
    Ok(())
}

#[derive(Default)]
struct PendingBroker {
    calls: AtomicUsize,
    started: Notify,
    confirm: Notify,
}

impl InputPublisher for PendingBroker {
    async fn publish(&self, message: OutgoingMessage) -> Result<()> {
        assert_eq!(message.qos, 1);
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.started.notify_one();
        self.confirm.notified().await;
        if message.wire == "false" {
            anyhow::bail!("Broker rejected publish");
        }
        Ok(())
    }
}

async fn federation_qos1_waits_for_puback_and_deduplicates_both_success_and_failure() -> Result<()>
{
    let f = fixture(false).await?;
    let id = f.activate().await?;
    let incoming = Delivery {
        links: f.target.clone(),
        publisher: PendingBroker::default(),
        state: DeliveryState::default(),
    };
    for (index, (value, status)) in [(true, "Success"), (false, "MqttPublishFailed")]
        .into_iter()
        .enumerate()
    {
        let mut first = f.packet(id);
        first["value"] = json!(value);
        let mut retry = first.clone();
        retry["route"]
            .as_array_mut()
            .unwrap()
            .insert(1, json!("e".repeat(64)));
        let repeat = async {
            incoming.publisher.started.notified().await;
            let duplicate = incoming.receive_verified(retry.clone());
            tokio::pin!(duplicate);
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut duplicate)
                    .await
                    .is_err()
            );
            assert!(f.target.transport.packets.lock().unwrap().is_empty());
            incoming.publisher.confirm.notify_one();
            duplicate.await
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::try_join!(incoming.receive_verified(first.clone()), repeat)
        })
        .await??;
        incoming.receive_verified(first.clone()).await?;
        assert_eq!(incoming.publisher.calls.load(Ordering::Relaxed), index + 1);
        let frames = std::mem::take(&mut *f.target.transport.packets.lock().unwrap());
        assert_eq!(frames.len(), 3);
        for frame in frames {
            let ack = &frame["signed_bytes"];
            assert_eq!(ack["type"], "Ack");
            assert_eq!(ack["status"], status);
            assert_eq!(ack["message_uuid"], first["message_uuid"]);
            assert_eq!(ack["proposal_uuid"], id.to_string());
        }
        for field in ["issued_at", "expires_at"] {
            let mut changed = first.clone();
            changed[field] =
                json!(first[field].as_i64().unwrap() + if field == "issued_at" { 1 } else { -1 });
            assert_eq!(
                incoming
                    .receive_verified(changed)
                    .await
                    .unwrap_err()
                    .to_string(),
                "InvalidFrame"
            );
        }
        assert!(f.target.transport.packets.lock().unwrap().is_empty());
    }
    let mut expiring = f.packet(id);
    expiring["expires_at"] = json!(1100);
    let expire = async {
        incoming.publisher.started.notified().await;
        f.target.transport.clock.store(1100, Ordering::Relaxed);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(incoming.receive_verified(expiring), expire)
    })
    .await?;
    assert_eq!(result.unwrap_err().to_string(), "PacketExpired");
    assert_eq!(incoming.publisher.calls.load(Ordering::Relaxed), 3);
    assert!(f.target.transport.packets.lock().unwrap().is_empty());
    Ok(())
}

async fn federation_delivery_rechecks_trust_link_state_and_payload_before_publish() -> Result<()> {
    let f = fixture(false).await?;
    let a = f.source.transport.fingerprint();
    let incoming = Delivery {
        links: f.target.clone(),
        publisher: Broker::default(),
        state: DeliveryState::default(),
    };
    let payload = f.prepare().await?;
    let proposal = Proposal::parse(&payload)?;
    let request = f.request(&payload).await?;
    f.target.negotiate(a, request.clone()).await?;
    let id = proposal.proposal_uuid;
    let packet = f.packet(id);
    let take_status = || {
        f.target.transport.packets.lock().unwrap().pop().unwrap()["signed_bytes"]["status"].clone()
    };
    incoming.receive_verified(packet.clone()).await?;
    assert_eq!(take_status(), "LinkNotActive");
    let record = f.db.store.proposal(a, id).await?.unwrap();
    let accept = || -> Result<Action> {
        Ok(Action::Accept {
            uuid: record.uuid,
            signature: signature(&f.in_key, payload.as_bytes())?,
        })
    };
    sqlx::query("UPDATE peers SET trust_status='Blocked' WHERE instance_key_hash=$1")
        .bind(a)
        .execute(&f.db.sql)
        .await?;
    assert_eq!(
        f.target
            .execute(&f.recipient, accept()?)
            .await
            .unwrap_err()
            .to_string(),
        "PeerTrustRequired"
    );
    assert_eq!(
        f.target
            .negotiate(a, request.clone())
            .await
            .unwrap_err()
            .to_string(),
        "PeerTrustRequired"
    );
    assert_eq!(
        incoming
            .receive_verified(packet.clone())
            .await
            .unwrap_err()
            .to_string(),
        "PeerTrustRequired"
    );
    assert!(f.target.transport.packets.lock().unwrap().is_empty());
    sqlx::query("UPDATE peers SET trust_status='Trust' WHERE instance_key_hash=$1")
        .bind(a)
        .execute(&f.db.sql)
        .await?;
    f.target.execute(&f.recipient, accept()?).await?;
    let mut bad = f.packet(id);
    bad["value"] = json!({"power":true});
    incoming.receive_verified(bad).await?;
    assert_eq!(take_status(), "UnitIoStateInvalid");
    incoming.receive_verified(f.packet(Uuid::new_v4())).await?;
    assert_eq!(take_status(), "LinkDeleted");
    assert!(incoming.publisher.0.lock().unwrap().is_empty());
    incoming.receive_verified(packet.clone()).await?;
    assert_eq!(take_status(), "Success");
    sqlx::query("UPDATE instance_settings SET pu_ff_federation_enable=false")
        .execute(&f.db.sql)
        .await?;
    assert!(incoming.receive_verified(packet.clone()).await.is_err());
    assert!(f.target.transport.packets.lock().unwrap().is_empty());
    sqlx::query("UPDATE instance_settings SET pu_ff_federation_enable=true")
        .execute(&f.db.sql)
        .await?;
    f.target
        .execute(&f.recipient, Action::Delete(record.uuid))
        .await?;
    incoming.receive_verified(packet.clone()).await?;
    assert_eq!(take_status(), "LinkDeleted");
    assert_eq!(incoming.publisher.0.lock().unwrap().len(), 1);
    assert_eq!(
        f.target
            .negotiate(a, request)
            .await
            .unwrap_err()
            .to_string(),
        "ProposalConflict"
    );
    let b = f.target.transport.fingerprint();
    let contract = f.target.transport.requests.lock().unwrap().pop().unwrap();
    let outgoing = f.db.store.proposal(b, id).await?.unwrap();
    f.source
        .execute(&f.author, Action::Delete(outgoing.uuid))
        .await?;
    assert_deleted(&f.db, id, 2).await?;
    for (service, user, uuid) in [
        (&f.source, &f.author, outgoing.uuid),
        (&f.target, &f.recipient, record.uuid),
    ] {
        let page = service
            .list(
                user,
                LinkFilter::default(),
                Page {
                    offset: 0,
                    limit: 1,
                },
            )
            .await?;
        assert_eq!(page.total_count, 0);
        assert!(page.items.is_empty());
        assert_eq!(
            service
                .execute(user, Action::Delete(uuid))
                .await
                .unwrap_err()
                .to_string(),
            "ProposalNotFound"
        );
    }
    let replacement = f.activate().await?;
    assert_ne!(replacement, id);
    assert_eq!(
        f.source
            .negotiate(b, contract)
            .await
            .unwrap_err()
            .to_string(),
        "ProposalNotFound"
    );
    incoming.receive_verified(packet).await?;
    assert_eq!(take_status(), "LinkDeleted");
    incoming.receive_verified(f.packet(replacement)).await?;
    assert_eq!(take_status(), "Success");
    assert_eq!(incoming.publisher.0.lock().unwrap().len(), 2);
    Ok(())
}

async fn federation_outbound_retries_once_then_records_ack_timeout_and_backpressure() -> Result<()>
{
    let f = fixture(false).await?;
    let id = f.activate().await?;
    let outgoing = Delivery {
        links: f.source.clone(),
        publisher: Broker::default(),
        state: DeliveryState::default(),
    };
    let transport = &f.source.transport;
    transport.ttl.store(1, Ordering::Relaxed);
    let mut expired = f.dispatch(id);
    expired.queued_at -= Duration::from_secs(2);
    outgoing.dispatch(expired).await?;
    assert!(transport.packets.lock().unwrap().is_empty());
    assert_eq!(
        f.delivery_error(id).await?.as_deref(),
        Some("PacketExpired")
    );
    transport
        .sends
        .lock()
        .unwrap()
        .extend([Attempt::AdvanceTo(1000), Attempt::AdvanceTo(22_000)]);
    tokio::time::timeout(Duration::from_secs(3), outgoing.dispatch(f.dispatch(id))).await??;
    assert_eq!(f.delivery_error(id).await?.as_deref(), Some("AckTimeout"));
    let frames = std::mem::take(&mut *transport.packets.lock().unwrap());
    assert_eq!(frames.len(), 2);
    let mut first = frames[0]["signed_bytes"].clone();
    let second = &frames[1]["signed_bytes"];
    assert_ne!(first["route"], second["route"]);
    first["route"] = second["route"].clone();
    assert_eq!(&first, second);
    assert_eq!(
        first["expires_at"].as_i64().unwrap() - first["issued_at"].as_i64().unwrap(),
        1000
    );
    let late_ack = json!({
        "type":"Ack", "protocol_version":"V1", "status":"Success",
        "message_uuid": first["message_uuid"], "proposal_uuid":id, "issued_at":1999,
        "expires_at":21999, "route":[f.target.transport.fingerprint(),"d".repeat(64),transport.fingerprint()]
    });
    assert_eq!(
        outgoing
            .receive_verified(late_ack)
            .await
            .unwrap_err()
            .to_string(),
        "PacketExpired"
    );
    assert_eq!(f.delivery_error(id).await?.as_deref(), Some("AckTimeout"));
    for (error, expected) in [
        ("PeerRateLimitExceeded", "PeerRateLimitExceeded"),
        ("ResponseTooLarge", "BufferFull"),
        ("StreamClosed", "RouteUnavailable"),
    ] {
        transport
            .sends
            .lock()
            .unwrap()
            .extend([Attempt::Fail(error), Attempt::Fail(error)]);
        outgoing.dispatch(f.dispatch(id)).await?;
        assert_eq!(f.delivery_error(id).await?.as_deref(), Some(expected));
        assert_eq!(
            std::mem::take(&mut *transport.packets.lock().unwrap()).len(),
            2
        );
    }
    Ok(())
}

async fn link_search_filters_visible_unit_names_before_pagination() -> Result<()> {
    let db = TestDatabase::new().await?;
    let creator = db.register(&TestDatabase::key()?).await?.uuid;
    let author = Agent::User(UserAgent {
        uuid: creator,
        role: UserRole::User,
    });
    let repo = db.local_repo(creator).await?;
    let hub = db
        .local_unit(creator, repo, "hub-one", Visibility::Private)
        .await?;
    let output = db
        .local_io(hub, "signal", Direction::Output, Visibility::Private, 0)
        .await?;
    for name in ["lamp_a", "lamp_b", "lampX"] {
        let unit = db
            .local_unit(creator, repo, name, Visibility::Private)
            .await?;
        let input = db
            .local_io(unit, "power", Direction::Input, Visibility::Private, 0)
            .await?;
        db.local_link(creator, output, input).await?;
    }
    let links = service(&db, &"a".repeat(64))?;
    let search = |s: &str| LinkFilter {
        search_string: Some(s.into()),
        external: Some(false),
        status: Some(LinkStatus::Active),
        ..Default::default()
    };
    let page = |offset| Page { offset, limit: 1 };
    let mut names = Vec::new();
    for offset in 0..=2 {
        let result = links.list(&author, search("LaMp_"), page(offset)).await?;
        assert_eq!(result.total_count, 2);
        assert_eq!(result.items.len(), usize::from(offset < 2));
        for item in result.items {
            assert_eq!(item.output_unit_name.as_deref(), Some("hub-one"));
            assert_eq!(item.output_topic_name.as_deref(), Some("signal"));
            assert_eq!(item.input_topic_name.as_deref(), Some("power"));
            names.push(item.input_unit_name.unwrap());
        }
    }
    names.sort();
    assert_eq!(names, ["lamp_a", "lamp_b"]);
    for (text, count) in [("hub", 3), ("   ", 3), ("power", 0), ("%", 0)] {
        assert_eq!(
            links
                .list(&author, search(text), page(0))
                .await?
                .total_count,
            count
        );
    }
    let outsider = Agent::User(UserAgent {
        uuid: Uuid::new_v4(),
        role: UserRole::Owner,
    });
    let result = links.list(&outsider, search("hub"), page(0)).await?;
    assert_eq!(result.total_count, 0);
    assert!(result.items.is_empty());
    Ok(())
}

async fn local_links_between_users_require_both_signatures_without_network() -> Result<()> {
    signed_links(true).await
}
async fn federation_link_negotiation_and_qos1_delivery_are_idempotent() -> Result<()> {
    signed_links(false).await
}

cases! {
    async link_search_filters_visible_unit_names_before_pagination,
    async federation_proposals_validate_owners_endpoints_signatures_and_compatibility,
    async federation_offer_timeout_preserves_pending_until_rejected_or_deleted,
    async federation_known_owner_key_is_omitted_and_retried_only_once_per_side,
    async federation_qos1_waits_for_puback_and_deduplicates_both_success_and_failure,
    async federation_delivery_rechecks_trust_link_state_and_payload_before_publish,
    async federation_outbound_retries_once_then_records_ack_timeout_and_backpressure,
    async local_links_between_users_require_both_signatures_without_network,
    async federation_link_negotiation_and_qos1_delivery_are_idempotent,
}
