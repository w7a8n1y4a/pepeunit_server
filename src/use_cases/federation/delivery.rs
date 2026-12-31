use anyhow::{Result, anyhow, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Semaphore, oneshot},
    time::timeout,
};
use uuid::Uuid;

use super::{
    links::{LinkSchemas, LinkStore, LinkTransport, Links, output_schema},
    protocol::Timing,
};
use crate::entities::{
    devices::{
        payload::{Codec, Declaration, Field, Payload, Routing},
        routing::{SelectedLink, UnitConversions},
        topics::Direction,
    },
    federation::links::{DeliveryStatus as Status, LinkStatus, Message, Packet, SignedLink},
};
use crate::use_cases::{
    devices::{
        messages::{BYTES_PER_KIB, MqttPayloadLimit},
        unit_io::UnitIoStore,
    },
    identity::login::LoginAccounts,
    telemetry::process_message::OutgoingMessage,
};

#[derive(Clone)]
pub struct Destination {
    pub peer: String,
    pub proposal: Uuid,
    pub input: Uuid,
}

pub struct Dispatch {
    pub output: Uuid,
    pub destination: Destination,
    pub value: Value,
    pub queued_at: Instant,
}

pub trait PacketTransport: LinkTransport {
    fn timing(&self) -> Timing;
    fn now(&self) -> i64;
    fn path(
        &self,
        target: &str,
        avoid: Option<&[String]>,
    ) -> impl Future<Output = Result<Vec<String>>> + Send;
    fn send_packet(&self, packet: Value) -> impl Future<Output = Result<()>> + Send;
    fn sign(&self, data: &[u8]) -> Result<String>;
}

pub trait InputPublisher: Send + Sync {
    fn publish(&self, message: OutgoingMessage) -> impl Future<Output = Result<()>> + Send;
}

struct Pending {
    link: Uuid,
    proposal: Uuid,
    expires_at: i64,
    routes: Vec<Vec<String>>,
    sender: oneshot::Sender<Status>,
}

struct Received {
    packet: Packet,
    size: usize,
    status: Status,
}

struct ReceiptCache {
    entries: HashMap<(String, Uuid), Received>,
    used: usize,
}

impl ReceiptCache {
    const CAPACITY: usize = 4096;
    const MAX_BYTES: usize = 16 * 1024 * 1024;
    fn reserve(&mut self, packet: &Packet, now: i64, size: usize) -> Result<Option<Status>> {
        let key = (packet.route[0].clone(), packet.message_uuid);
        if let Some(record) = self.entries.get(&key) {
            ensure!(packet.matches_retry(&record.packet), "InvalidFrame");
            return Ok(Some(record.status));
        }
        if self.entries.len() >= Self::CAPACITY || self.used + size > Self::MAX_BYTES {
            self.entries.retain(|_, received| {
                if received.packet.expires_at <= now {
                    self.used -= received.size;
                    false
                } else {
                    true
                }
            });
        }
        if self.entries.len() >= Self::CAPACITY || self.used + size > Self::MAX_BYTES {
            return Ok(Some(Status::BufferFull));
        }
        self.used += size;
        self.entries.insert(
            key,
            Received {
                packet: packet.clone(),
                size,
                status: Status::MqttPublishFailed,
            },
        );
        Ok(None)
    }
}

pub struct DeliveryState {
    pending: Mutex<HashMap<Uuid, Pending>>,
    received: Mutex<ReceiptCache>,
    incoming: Semaphore,
    serial: [Semaphore; 64],
}

impl Default for DeliveryState {
    fn default() -> Self {
        Self {
            pending: Mutex::default(),
            received: Mutex::new(ReceiptCache {
                entries: HashMap::new(),
                used: 0,
            }),
            incoming: Semaphore::new(256),
            serial: std::array::from_fn(|_| Semaphore::new(1)),
        }
    }
}

impl DeliveryState {
    pub fn cancel(&self, link: Uuid) {
        self.pending
            .lock()
            .unwrap()
            .retain(|_, entry| entry.link != link);
    }
    pub fn cancel_peer(&self, who: &str) {
        {
            let mut pending = self.pending.lock().unwrap();
            for (_, entry) in pending.extract_if(|_, entry| {
                entry
                    .routes
                    .retain(|route| !route.iter().any(|peer| peer == who));
                entry.routes.is_empty()
            }) {
                let _ = entry.sender.send(Status::RouteUnavailable);
            }
        }
        let mut cache = self.received.lock().unwrap();
        cache.entries.retain(|(source, _), _| source != who);
        cache.used = cache.entries.values().map(|record| record.size).sum();
    }

    fn acknowledge(&self, packet: &Packet, status: Status) -> Result<()> {
        let mut pending = self.pending.lock().unwrap();
        let Some(expected) = pending.get(&packet.message_uuid) else {
            return Ok(());
        };
        ensure!(
            expected.proposal == packet.proposal_uuid
                && expected
                    .routes
                    .iter()
                    .any(|route| route.iter().rev().eq(packet.route.iter())),
            "InvalidFrame"
        );
        ensure!(packet.issued_at < expected.expires_at, "InvalidPacketTime");
        if let Some(entry) = pending.remove(&packet.message_uuid) {
            let _ = entry.sender.send(status);
        }
        Ok(())
    }
}

pub struct Delivery<R, T, V, D, N, P> {
    pub links: Arc<Links<R, T, V, D, N>>,
    pub publisher: P,
    pub state: DeliveryState,
}

fn ttl(settings: Timing) -> i64 {
    (settings.unit_io_ttl * 1000.0) as i64
}

pub fn outgoing_value(value: &Payload) -> Value {
    match value {
        Payload::Json(data) => data.clone(),
        Payload::Text(text) => Value::String(text.clone()),
        Payload::Raw(bytes) => Value::String(STANDARD.encode(bytes)),
    }
}

pub fn input_wire(
    output: &Declaration,
    input: &Declaration,
    input_uuid: Uuid,
    value: &Value,
    units: &UnitConversions,
) -> Result<Bytes> {
    let payload = match output.codec {
        Codec::Json => Payload::Json(value.clone()),
        Codec::Utf8 => Payload::Text(
            value
                .as_str()
                .ok_or_else(|| anyhow!("UnitIoStateInvalid"))?
                .to_owned(),
        ),
        Codec::Raw => Payload::Raw(
            STANDARD
                .decode(
                    value
                        .as_str()
                        .ok_or_else(|| anyhow!("UnitIoStateInvalid"))?,
                )?
                .into(),
        ),
    };
    let wire = output.encode(payload)?;
    let payload = output.decode(&wire)?;
    let converted = if output.routing == Some(Routing::SelectedLink) {
        ensure!(
            value[SelectedLink::INPUT]
                .as_str()
                .and_then(|v| Uuid::parse_str(v).ok())
                == Some(input_uuid),
            "InvalidUnitIo"
        );
        let field = SelectedLink::data_field(&output.field, value[Field::ACTION].as_str())
            .ok_or_else(|| anyhow!("UnitIoStateInvalid"))?;
        let data = value
            .get(SelectedLink::DATA)
            .ok_or_else(|| anyhow!("UnitIoStateInvalid"))?;
        Payload::Json(units.convert_json(data, Some(field), &input.field)?)
    } else {
        units.convert(&payload, &output.field, &input.field)?
    };
    Ok(input.encode(converted)?)
}

impl<R, T, V, D, N, P> Delivery<R, T, V, D, N, P>
where
    R: LinkStore + UnitIoStore + LoginAccounts + MqttPayloadLimit,
    T: PacketTransport,
    V: Send + Sync,
    D: LinkSchemas,
    N: Send + Sync,
    P: InputPublisher,
{
    fn remaining(&self, deadline: i64) -> Duration {
        Duration::from_millis(deadline.saturating_sub(self.links.transport.now()).max(0) as u64)
    }

    async fn transmit(&self, packet: &Packet) -> Result<()> {
        let signed = serde_json::to_value(packet)?;
        let signature = self.links.transport.sign(&serde_json::to_vec(&signed)?)?;
        ensure!(
            self.links.transport.now() < packet.expires_at,
            "PacketExpired"
        );
        self.links
            .transport
            .send_packet(json!({"signed_bytes":signed,"signature":signature}))
            .await
    }

    pub async fn dispatch(&self, dispatch: Dispatch) -> Result<()> {
        let peer = &dispatch.destination.peer;
        let proposal = dispatch.destination.proposal;
        let Some(link) = self.links.store.proposal(peer, proposal).await? else {
            return Ok(());
        };
        ensure!(
            link.direction == Direction::Output
                && link.local().unit_io_uuid == dispatch.output
                && link.status == LinkStatus::Active
                && link.remote().unit_io_uuid == dispatch.destination.input,
            "InvalidFrame"
        );
        if !self.links.store.billing_allows(link.creator_uuid) {
            return Ok(());
        }
        let status = self.deliver(&link, dispatch).await.unwrap_or_else(|error| {
            tracing::debug!(%error, %proposal, "Federation delivery failed");
            match error.to_string().as_str() {
                "PeerRateLimitExceeded" => Status::PeerRateLimitExceeded,
                "ResponseTooLarge" | "BufferFull" => Status::BufferFull,
                "PacketExpired" => Status::PacketExpired,
                _ => Status::RouteUnavailable,
            }
        });
        if status == Status::Success {
            self.links
                .store
                .delivered_external_output(link.creator_uuid, link.local().unit_io_uuid);
        }
        let result = serde_json::to_value(status)?;
        self.links
            .store
            .delivery_result(
                link.uuid,
                if status == Status::Success {
                    None
                } else {
                    result.as_str()
                },
            )
            .await
    }

    async fn deliver(&self, link: &SignedLink, dispatch: Dispatch) -> Result<Status> {
        let settings = self.links.transport.timing();
        let ttl = ttl(settings);
        let issued_at = self
            .links
            .transport
            .now()
            .saturating_sub(dispatch.queued_at.elapsed().as_millis() as i64);
        let expires_at = issued_at + ttl;
        if self.links.transport.now() >= expires_at {
            return Ok(Status::PacketExpired);
        }
        let peer = &dispatch.destination.peer;
        ensure!(
            settings.enabled && self.links.store.peer_allowed(peer).await?,
            "PeerTrustRequired"
        );
        let route = self.links.transport.path(peer, None).await?;
        let mut packet = Packet {
            protocol_version: "V1".into(),
            route,
            message_uuid: Uuid::new_v4(),
            proposal_uuid: link.proposal.proposal_uuid,
            issued_at,
            expires_at,
            message: Message::Data {
                value: dispatch.value,
            },
        };
        let (sender, mut receiver) = oneshot::channel();
        let id = packet.message_uuid;
        self.state.pending.lock().unwrap().insert(
            id,
            Pending {
                link: link.uuid,
                proposal: packet.proposal_uuid,
                expires_at,
                routes: vec![packet.route.clone()],
                sender,
            },
        );
        let first_wait = Duration::from_millis((ttl / 4) as u64);
        let result = async {
            let sent = timeout(self.remaining(expires_at), self.transmit(&packet))
                .await
                .is_ok_and(|r| r.is_ok());
            if sent
                && let Ok(status) =
                    timeout(first_wait.min(self.remaining(expires_at)), &mut receiver).await
            {
                return Ok(status.unwrap_or(Status::LinkDeleted));
            }
            if self.links.transport.now() < expires_at {
                let other = self.links.transport.path(peer, Some(&packet.route)).await;
                if let Ok(other) = other {
                    packet.route = other;
                    if !self.links.store.peer_allowed(peer).await? {
                        return Ok(Status::RouteUnavailable);
                    }
                    if !self
                        .links
                        .store
                        .owned(link.creator_uuid, link.uuid)
                        .await?
                        .is_some_and(|record| record.status == LinkStatus::Active)
                    {
                        return Ok(Status::LinkDeleted);
                    }
                    let pending = {
                        let mut guard = self.state.pending.lock().unwrap();
                        guard
                            .get_mut(&id)
                            .map(|p| p.routes.push(packet.route.clone()))
                            .is_some()
                    };
                    if pending {
                        let retried =
                            timeout(self.remaining(expires_at), self.transmit(&packet)).await;
                        if !sent {
                            retried.map_err(|_| anyhow!("PacketExpired"))??;
                        }
                    }
                } else if !sent {
                    return Ok(Status::RouteUnavailable);
                }
            }
            let deadline = expires_at + Packet::MAX_TTL_MS;
            Ok(match timeout(self.remaining(deadline), receiver).await {
                Ok(Ok(status)) => status,
                Ok(Err(_)) => Status::LinkDeleted,
                Err(_) => Status::AckTimeout,
            })
        }
        .await;
        self.state.pending.lock().unwrap().remove(&id);
        result
    }

    pub async fn receive_verified(&self, signed: Value) -> Result<()> {
        let settings = self.links.transport.timing();
        ensure!(settings.enabled, "FederationDisabled");
        let size = serde_json::to_vec(&signed)?.len();
        let packet: Packet = serde_json::from_value(signed).map_err(|_| anyhow!("InvalidFrame"))?;
        packet.verify(
            self.links.transport.fingerprint(),
            self.links.transport.now(),
            settings.tolerance_ms(),
        )?;
        let source = &packet.route[0];
        ensure!(
            self.links.store.peer_allowed(source).await?,
            "PeerTrustRequired"
        );
        if let Message::Ack { status } = packet.message {
            ensure!(
                self.links.transport.now() < packet.expires_at,
                "PacketExpired"
            );
            return self.state.acknowledge(&packet, status);
        }
        let status = match self.state.incoming.try_acquire() {
            Ok(_permit) => self.receive_data(&packet, size).await?,
            Err(_) => Status::BufferFull,
        };
        let issued_at = self.links.transport.now();
        ensure!(issued_at < packet.expires_at, "PacketExpired");
        self.transmit(&Packet {
            protocol_version: packet.protocol_version,
            route: packet.route.into_iter().rev().collect(),
            message_uuid: packet.message_uuid,
            proposal_uuid: packet.proposal_uuid,
            issued_at,
            expires_at: issued_at + ttl(settings),
            message: Message::Ack { status },
        })
        .await
    }

    async fn receive_data(&self, packet: &Packet, size: usize) -> Result<Status> {
        let source = &packet.route[0];
        let store = &self.links.store;
        let Some(link) = store.proposal(source, packet.proposal_uuid).await? else {
            return Ok(Status::LinkDeleted);
        };
        ensure!(
            link.direction == Direction::Input
                && link.local().instance_key_hash == self.links.transport.fingerprint(),
            "InvalidFrame"
        );
        if link.status != LinkStatus::Active {
            return Ok(Status::LinkNotActive);
        }
        let io = link.local().unit_io_uuid;
        let shard = (io.as_u128() % self.state.serial.len() as u128) as usize;
        let _guard = timeout(
            self.remaining(packet.expires_at),
            self.state.serial[shard].acquire(),
        )
        .await??;
        ensure!(
            self.links.transport.now() < packet.expires_at,
            "PacketExpired"
        );
        let previous = self.state.received.lock().unwrap().reserve(
            packet,
            self.links.transport.now(),
            size,
        )?;
        let status = if let Some(cached) = previous {
            cached
        } else {
            let value = match &packet.message {
                Message::Data { value } => value,
                _ => return Err(anyhow!("InvalidFrame")),
            };
            let outcome = self
                .publish(&link, value, packet.expires_at)
                .await
                .unwrap_or_else(|error| {
                    tracing::debug!(%error,%io,"Invalid federated UnitIO payload");
                    Status::UnitIoStateInvalid
                });
            if let Some(entry) = self
                .state
                .received
                .lock()
                .unwrap()
                .entries
                .get_mut(&(source.clone(), packet.message_uuid))
            {
                entry.status = outcome;
            }
            outcome
        };
        if store.owned(link.creator_uuid, link.uuid).await?.is_none() {
            return Ok(Status::LinkDeleted);
        }
        Ok(status)
    }

    async fn publish(&self, link: &SignedLink, value: &Value, deadline: i64) -> Result<Status> {
        let port = link.local();
        let store = &self.links.store;
        let io = store
            .unit_io(port.unit_io_uuid)
            .await?
            .ok_or_else(|| anyhow!("InvalidUnitIo"))?;
        ensure!(
            io.direction == Direction::Input
                && io.creator_uuid == link.creator_uuid
                && io.unit_uuid == port.unit_uuid,
            "InvalidUnitIo"
        );
        let user = store
            .find_by_id(io.creator_uuid)
            .await?
            .ok_or_else(|| anyhow!("OwnerVerificationFailed"))?;
        ensure!(
            user.hash_public_key == port.owner_key_hash,
            "OwnerVerificationFailed"
        );
        let input = self.links.schemas.field(&io).await?;
        let output = output_schema(&link.output_declaration)?;
        let units = self.links.schemas.compatible(&output, &input).await?;
        let wire = input_wire(&output, &input, io.uuid, value, &units)?;
        ensure!(
            (wire.len() as i64) <= i64::from(store.mqtt_payload_kib().await?) * BYTES_PER_KIB,
            "UnitIoStateInvalid"
        );
        if !store.peer_allowed(&link.remote().instance_key_hash).await?
            || !store
                .owned(link.creator_uuid, link.uuid)
                .await?
                .is_some_and(|record| record.status == LinkStatus::Active)
        {
            return Ok(Status::LinkDeleted);
        }
        ensure!(self.links.transport.now() < deadline, "PacketExpired");
        if !store.billing_allows(io.creator_uuid) {
            return Ok(Status::MqttPublishFailed);
        }
        let message = OutgoingMessage {
            is_external: true,
            unit_io_uuid: io.uuid,
            wire,
            qos: 1,
            routing_timestamp: None,
        };
        let result = timeout(self.remaining(deadline), self.publisher.publish(message)).await;
        Ok(if result.is_ok_and(|r| r.is_ok()) {
            Status::Success
        } else {
            Status::MqttPublishFailed
        })
    }
}
