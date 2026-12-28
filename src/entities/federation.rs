pub mod links;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use url::{ParseError, Url};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub enum PeerTrust {
    New,
    Trust,
    Pending,
    #[serde(rename = "Blocked", alias = "Blocking")]
    Blocking,
}

impl PeerTrust {
    pub const ALL: [Self; 4] = [Self::Trust, Self::Pending, Self::New, Self::Blocking];

    pub fn parse(value: &str) -> Option<Self> {
        if value == "Blocking" {
            return Some(Self::Blocking);
        }
        Self::ALL
            .into_iter()
            .find(|status| status.as_wire() == value)
    }

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::New => "New",
            Self::Trust => "Trust",
            Self::Pending => "Pending",
            Self::Blocking => "Blocked",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum CollectionStatus {
    Success,
    Timeout,
    Error,
    Blocking,
}

impl CollectionStatus {
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Success => "Success",
            Self::Timeout => "Timeout",
            Self::Error => "Error",
            Self::Blocking => "Blocking",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "Success" => Some(Self::Success),
            "Timeout" => Some(Self::Timeout),
            "Error" => Some(Self::Error),
            "Blocking" => Some(Self::Blocking),
            _ => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PeerAddressError {
    #[error("Peer URL scheme must be http or https")]
    Scheme,
    #[error("Peer URL must include a host")]
    Host,
    #[error("Peer URL must not include query or fragment")]
    Query,
    #[error("Peer URL must not include credentials")]
    Credentials,
    #[error("Peer URL must point to the \"/api/v1/instance\" endpoint")]
    Endpoint,
    #[error("{0}")]
    Syntax(ParseError),
}

pub struct PeerAddress;

impl PeerAddress {
    pub const CURRENT_PATH: &str = "/api/v1/instance";

    pub fn normalize(input: &str) -> Result<String, PeerAddressError> {
        let input = input.trim();
        let (scheme, rest) = input.split_once(':').ok_or(PeerAddressError::Scheme)?;
        let scheme = scheme.to_ascii_lowercase();
        if !matches!(scheme.as_str(), "http" | "https") {
            return Err(PeerAddressError::Scheme);
        }
        let rest = rest.strip_prefix("//").ok_or(PeerAddressError::Host)?;
        let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, suffix) = rest.split_at(authority_end);
        let (credentials, host) = authority.rsplit_once('@').unwrap_or(("", authority));
        if host.is_empty() || host.starts_with(':') {
            return Err(PeerAddressError::Host);
        }
        if suffix.contains(['?', '#']) {
            return Err(PeerAddressError::Query);
        }
        if !credentials.is_empty() && credentials != ":" {
            return Err(PeerAddressError::Credentials);
        }
        let path = suffix.trim_end_matches('/');
        if path != Self::CURRENT_PATH {
            return Err(PeerAddressError::Endpoint);
        }
        let parsed = Url::parse(&format!("{scheme}://{host}")).map_err(PeerAddressError::Syntax)?;
        let explicit_port = if host.starts_with('[') {
            host.split_once("]:").map(|(_, port)| port)
        } else {
            host.split_once(':').map(|(_, port)| port)
        };
        let port = explicit_port
            .filter(|port| !port.is_empty())
            .and_then(|port| port.parse::<u16>().ok());
        let host = parsed.host_str().ok_or(PeerAddressError::Host)?;
        Ok(match port {
            Some(port) => format!("{scheme}://{host}:{port}{path}"),
            None => format!("{scheme}://{host}{path}"),
        })
    }
}

#[derive(Debug, Serialize)]
pub struct Peer {
    pub uuid: Uuid,
    pub url: String,
    pub trust_status: PeerTrust,
    pub instance_key_hash: Option<String>,
    pub relay_instance_key_hashes: Vec<String>,
    pub block_reason: Option<String>,
    #[serde(skip)]
    pub public_key: Option<Vec<u8>>,
    pub last_ping: Option<f64>,
    pub last_collection_status: Option<CollectionStatus>,
    pub last_success_datetime: Option<DateTime<Utc>>,
    pub last_attempt_datetime: Option<DateTime<Utc>>,
    pub consecutive_success_count: i32,
    pub last_collection_error: Option<String>,
    pub state: Option<Map<String, Value>>,
    pub create_datetime: DateTime<Utc>,
}

impl Peer {
    pub fn new(url: String, trust_status: PeerTrust, at: DateTime<Utc>) -> Self {
        Self {
            uuid: Uuid::new_v4(),
            url,
            trust_status,
            instance_key_hash: None,
            relay_instance_key_hashes: vec![],
            block_reason: None,
            public_key: None,
            create_datetime: at,
            last_ping: None,
            last_collection_status: None,
            last_success_datetime: None,
            last_attempt_datetime: None,
            consecutive_success_count: 0,
            last_collection_error: None,
            state: None,
        }
    }
}
