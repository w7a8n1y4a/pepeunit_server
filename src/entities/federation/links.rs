use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::entities::devices::topics::Direction;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub instance_key_hash: String,
    pub unit_uuid: Uuid,
    pub unit_io_uuid: Uuid,
    pub owner_key_hash: String,
}

impl Endpoint {
    pub fn valid(&self) -> bool {
        !self.unit_uuid.is_nil()
            && !self.unit_io_uuid.is_nil()
            && [&self.instance_key_hash, &self.owner_key_hash]
                .into_iter()
                .all(|hash| {
                    hash.len() == 64
                        && hash
                            .bytes()
                            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Proposal {
    pub proposal_uuid: Uuid,
    pub output: Endpoint,
    pub input: Endpoint,
}

impl Proposal {
    pub fn parse(text: &str) -> Result<Self> {
        ensure!(text.len() <= 4096, "InvalidFrame");
        let value: Self =
            serde_json::from_str(text).map_err(|_| anyhow::anyhow!("InvalidFrame"))?;
        ensure!(
            !value.proposal_uuid.is_nil()
                && value.output.valid()
                && value.input.valid()
                && (!value.internal() || value.output.owner_key_hash != value.input.owner_key_hash),
            "InvalidUnitIo"
        );
        Ok(value)
    }

    pub fn internal(&self) -> bool {
        self.output.instance_key_hash == self.input.instance_key_hash
    }

    pub fn sides(&self, local: Direction) -> (&Endpoint, &Endpoint) {
        match local {
            Direction::Output => (&self.output, &self.input),
            Direction::Input => (&self.input, &self.output),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Contract {
    pub payload: String,
    #[serde(default)]
    pub output_public_key: String,
    pub output_signature: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_public_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_signature: Option<String>,
}

#[derive(Clone, Copy, Deserialize, Serialize, Debug, PartialEq, Eq)]
pub enum LinkStatus {
    Pending,
    Active,
}

impl LinkStatus {
    pub fn name(self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::Active => "Active",
        }
    }
}

#[derive(Clone)]
pub struct SignedLink {
    pub uuid: Uuid,
    pub creator_uuid: Uuid,
    pub direction: Direction,
    pub proposal: Proposal,
    pub contract: Contract,
    pub output_declaration: Value,
    pub status: LinkStatus,
    pub last_delivery_error: Option<String>,
}

impl SignedLink {
    pub fn local(&self) -> &Endpoint {
        self.proposal.sides(self.direction).0
    }

    pub fn remote(&self) -> &Endpoint {
        self.proposal.sides(self.direction).1
    }

    pub fn matches_proposal(&self, other: &Self) -> bool {
        self.direction == other.direction
            && self.creator_uuid == other.creator_uuid
            && self.contract.payload == other.contract.payload
            && self.contract.output_signature == other.contract.output_signature
            && self.contract.output_public_key == other.contract.output_public_key
            && self.output_declaration == other.output_declaration
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "stage", deny_unknown_fields)]
pub enum LinkRequest {
    Proposal {
        output_declaration: Value,
        contract: Contract,
    },
    Contract {
        proposal_uuid: Uuid,
        input_public_key: Option<String>,
        input_signature: String,
    },
}

#[derive(Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Debug)]
pub enum DeliveryStatus {
    Success,
    LinkDeleted,
    LinkNotActive,
    UnitIoStateInvalid,
    BufferFull,
    PeerRateLimitExceeded,
    MqttPublishFailed,
    PacketExpired,
    AckTimeout,
    RouteUnavailable,
}

#[derive(Deserialize, Serialize, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "type", deny_unknown_fields)]
pub enum Message {
    Data { value: Value },
    Ack { status: DeliveryStatus },
}

#[derive(Deserialize, Serialize, Clone, Debug, PartialEq, Eq)]
pub struct Packet {
    pub protocol_version: String,
    pub route: Vec<String>,
    pub message_uuid: Uuid,
    pub proposal_uuid: Uuid,
    pub issued_at: i64,
    pub expires_at: i64,
    #[serde(flatten)]
    pub message: Message,
}

impl Packet {
    pub const MAX_TTL_MS: i64 = 20_000;

    pub fn verify(&self, local: &str, now: i64, tolerance: i64) -> Result<()> {
        ensure!(
            self.protocol_version == "V1"
                && !self.message_uuid.is_nil()
                && !self.proposal_uuid.is_nil()
                && (2..=4).contains(&self.route.len())
                && self.route.last().is_some_and(|id| id == local)
                && self
                    .route
                    .iter()
                    .enumerate()
                    .all(|(i, id)| !self.route[..i].contains(id)),
            "InvalidFrame"
        );
        ensure!(
            self.issued_at <= now.saturating_add(tolerance)
                && (1..=Self::MAX_TTL_MS).contains(&self.expires_at.saturating_sub(self.issued_at)),
            "InvalidPacketTime"
        );
        ensure!(now < self.expires_at, "PacketExpired");
        Ok(())
    }

    pub fn matches_retry(&self, other: &Self) -> bool {
        self.message_uuid == other.message_uuid
            && self.proposal_uuid == other.proposal_uuid
            && self.issued_at == other.issued_at
            && self.expires_at == other.expires_at
            && self.message == other.message
            && self.protocol_version == other.protocol_version
            && self.route.first() == other.route.first()
            && self.route.last() == other.route.last()
    }
}
