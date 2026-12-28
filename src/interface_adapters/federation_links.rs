use std::sync::{Arc, Weak};

use anyhow::{Result, anyhow};
use serde_json::Value;

use crate::interface_adapters::{
    federation::{Federation, LinkHandler},
    inbound::mqtt::MqttPublisher,
    outbound::{
        documents::unit_manifest::UnitManifestRepository, postgres::PostgresStore,
        processor_configuration::PostgresDefinitions, redis::ProcessorReload,
        security::signatures::Mldsa87,
    },
};
use crate::use_cases::{
    devices::links::CompareLinkContracts,
    federation::{
        delivery::{Delivery, InputPublisher, PacketTransport},
        links::LinkTransport,
        protocol::{Command, Timing},
    },
    telemetry::process_message::OutgoingMessage,
};

type Schemas = CompareLinkContracts<
    PostgresStore,
    PostgresStore,
    Arc<UnitManifestRepository>,
    PostgresDefinitions,
>;
pub type ActiveLinks<P = MqttPublisher> =
    Delivery<PostgresStore, Federation, Mldsa87, Schemas, ProcessorReload, P>;

pub struct IncomingLinks<P>(pub Weak<ActiveLinks<P>>);

#[tonic::async_trait]
impl<P: InputPublisher + 'static> LinkHandler for IncomingLinks<P> {
    fn cancel_peer(&self, who: &str) {
        if let Some(service) = self.0.upgrade() {
            service.state.cancel_peer(who);
        }
    }
    async fn negotiate(&self, source: &str, request: Value) -> Result<Value> {
        self.0
            .upgrade()
            .ok_or_else(|| anyhow!("StreamClosed"))?
            .links
            .negotiate(source, request)
            .await
    }
    async fn packet(&self, mut packet: Value) -> Result<()> {
        self.0
            .upgrade()
            .ok_or_else(|| anyhow!("StreamClosed"))?
            .receive_verified(packet["signed_bytes"].take())
            .await
    }
}

impl LinkTransport for Federation {
    fn fingerprint(&self) -> &str {
        self.fingerprint()
    }
    async fn request(&self, target: &str, body: Value) -> Result<Value> {
        self.request(target, Command::NegotiateUnitIOLink.name(), body)
            .await
    }
}

impl PacketTransport for Federation {
    fn timing(&self) -> Timing {
        self.timing()
    }
    fn now(&self) -> i64 {
        self.now()
    }
    async fn path(&self, target: &str, avoid: Option<&[String]>) -> Result<Vec<String>> {
        self.path(target, avoid).await
    }
    async fn send_packet(&self, packet: Value) -> Result<()> {
        self.send_packet(packet).await
    }
    fn sign(&self, data: &[u8]) -> Result<String> {
        self.sign(data)
    }
}

impl InputPublisher for MqttPublisher {
    async fn publish(&self, message: OutgoingMessage) -> Result<()> {
        self.publish(message).await
    }
}
