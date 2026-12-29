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

#[path = "federation_links/delivery.rs"]
pub(in crate::tests::integration) mod delivery;
#[path = "federation_links/negotiation.rs"]
pub(in crate::tests::integration) mod negotiation;
#[path = "federation_links/signed.rs"]
pub(in crate::tests::integration) mod signed;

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
        let status = if matches!(body["stage"].as_str(), Some("Proposal" | "InputProposal")) {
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
    sqlx::query("UPDATE instance_settings SET pu_ff_federation_enable=$1")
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
    {
        let broker = receiving.publisher.0.lock().unwrap();
        assert_eq!(broker.len(), 1);
        assert_eq!(broker[0].wire, "true");
        assert_eq!(broker[0].qos, 1);
        assert_eq!(broker[0].unit_io_uuid, input_id);
    }
    signed::reverse_across_gateway(
        &sending,
        &receiving,
        (&author, &out_key, active.uuid),
        (&recipient, &in_key, received.uuid),
        &active.proposal,
    )
    .await
}
