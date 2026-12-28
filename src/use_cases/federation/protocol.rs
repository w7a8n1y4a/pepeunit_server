use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;
use url::{Host, Url};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum Command {
    GetInstance,
    ListPeers,
    ListRepositories,
    SearchUsers,
    SearchUnits,
    ListUnitIO,
    NegotiateUnitIOLink,
    VerifyPeer,
}

impl Command {
    pub fn parse(name: &str) -> Result<Self> {
        serde_json::from_value(Value::String(name.into()))
            .map_err(|_| anyhow::anyhow!("InvalidRequest"))
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::GetInstance => "GetInstance",
            Self::ListPeers => "ListPeers",
            Self::ListRepositories => "ListRepositories",
            Self::SearchUsers => "SearchUsers",
            Self::SearchUnits => "SearchUnits",
            Self::ListUnitIO => "ListUnitIO",
            Self::NegotiateUnitIOLink => "NegotiateUnitIOLink",
            Self::VerifyPeer => "VerifyPeer",
        }
    }
    pub fn list_field(self) -> Option<&'static str> {
        match self {
            Self::ListPeers => Some("peers"),
            Self::ListRepositories => Some("repos"),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
pub struct Timing {
    pub enabled: bool,
    pub grpc_timeout: f64,
    pub unit_io_ttl: f64,
    pub ntp_tolerance: f64,
    pub federation_publication_interval: f64,
}
impl Timing {
    pub fn deadline(self) -> Duration {
        Duration::from_secs_f64(self.grpc_timeout)
    }
    pub fn tolerance_ms(self) -> i64 {
        (self.ntp_tolerance * 1000.0) as i64
    }
    pub fn check_card(self, card: &Value, now: i64) -> Result<i64> {
        let stamp = card["time"]["instance_datetime"]
            .as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .ok_or_else(|| anyhow::anyhow!("InvalidResponse"))?
            .timestamp_millis();
        ensure!(
            stamp <= now + self.tolerance_ms()
                && now - stamp <= (self.grpc_timeout * 1000.0) as i64,
            "InvalidResponse"
        );
        let instance = &card["instance"];
        ensure!(
            instance["version"].is_string()
                && instance["license"].is_string()
                && instance["feature_flags"].is_object()
                && instance["settings"].is_object(),
            "InvalidResponse"
        );
        let supported: Vec<String> =
            serde_json::from_value(instance["supported_protocol_versions"].clone())?;
        let deprecated: Vec<String> =
            serde_json::from_value(instance["deprecated_protocol_versions"].clone())?;
        check_versions(&supported, &deprecated)?;
        for name in [
            "user_count",
            "repo_count",
            "unit_count",
            "unit_io_count",
            "internal_link_count",
            "external_link_count",
            "trust_peer_count",
        ] {
            ensure!(
                card["state"][name]
                    .as_u64()
                    .is_some_and(|n| n <= i32::MAX as u64),
                "InvalidResponse"
            );
        }
        ensure!(
            card["image_bin"]
                .as_str()
                .is_some_and(|v| v.len() <= 1024 * 1024),
            "InvalidResponse"
        );
        Ok(stamp)
    }
}
pub fn check_versions(supported: &[String], deprecated: &[String]) -> Result<()> {
    ensure!(
        !supported.is_empty()
            && supported.len() <= 32
            && supported.iter().all(|v| !v.is_empty() && v.len() <= 32)
            && deprecated.iter().all(|v| supported.contains(v)),
        "InvalidProtocolVersions"
    );
    Ok(())
}
pub fn fingerprint_valid(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|c| c.is_ascii_digit() || matches!(c, b'a'..=b'f'))
}
pub fn public_address(raw: &str) -> Result<String> {
    ensure!(
        raw.len() <= 2048 && !raw.contains(['@', '\\', '?', '#']) && raw.trim() == raw,
        "InvalidPeerUrl"
    );
    let url = Url::parse(raw)?;
    ensure!(
        url.scheme() == "https"
            && url.host().is_some()
            && url.path() == "/"
            && url.port() != Some(0)
            && !raw
                .trim_end_matches('/')
                .split_once("://")
                .is_none_or(|(_, rest)| rest.contains('/')),
        "InvalidPeerUrl"
    );
    if let Some(Host::Domain(host)) = url.host() {
        ensure!(
            host.contains('.') && !host.ends_with(".localhost"),
            "InvalidPeerUrl"
        );
    }
    Ok(url.origin().ascii_serialization())
}

#[derive(Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Search {
    pub search_string: Option<String>,
    pub uuids: Option<Vec<Uuid>>,
    pub unit_io_uuids: Option<Vec<Uuid>>,
    pub hash_public_key: Option<String>,
    pub creator_uuid: Option<Uuid>,
    pub repository_url: Option<String>,
    pub offset: i64,
    pub limit: i64,
}
impl Search {
    pub fn parse(command: Command, value: Value) -> Result<Self> {
        let filters: Self =
            serde_json::from_value(value).map_err(|_| anyhow::anyhow!("InvalidRequest"))?;
        ensure!(
            (1..=50).contains(&filters.limit)
                && filters.offset >= 0
                && filters
                    .search_string
                    .as_ref()
                    .is_none_or(|s| s.len() <= 256)
                && [&filters.uuids, &filters.unit_io_uuids]
                    .iter()
                    .all(|ids| ids.as_ref().is_none_or(|ids| (1..=50).contains(&ids.len()))),
            "InvalidRequest"
        );
        match command {
            Command::SearchUsers => ensure!(
                filters.creator_uuid.is_none()
                    && filters.repository_url.is_none()
                    && filters.unit_io_uuids.is_none()
                    && filters
                        .hash_public_key
                        .as_deref()
                        .is_none_or(fingerprint_valid),
                "InvalidRequest"
            ),
            Command::SearchUnits => ensure!(
                filters.hash_public_key.is_none()
                    && filters
                        .repository_url
                        .as_deref()
                        .is_none_or(crate::entities::repositories::RepositoryAddress::is_valid),
                "InvalidRequest"
            ),
            _ => bail!("InvalidRequest"),
        }
        Ok(filters)
    }
}

#[derive(Deserialize, Copy, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Page {
    pub limit: usize,
    pub offset: usize,
}
impl Page {
    pub fn from_request(value: Value) -> Result<Self> {
        let page: Self =
            serde_json::from_value(value).map_err(|_| anyhow::anyhow!("InvalidRequest"))?;
        ensure!((1..=50).contains(&page.limit), "InvalidRequest");
        Ok(page)
    }
    pub fn validate(self, count: usize, length: usize) -> Result<usize> {
        let next = self
            .offset
            .checked_add(length)
            .ok_or_else(|| anyhow::anyhow!("InvalidResponse"))?;
        ensure!(
            (1..=50).contains(&self.limit)
                && length <= self.limit
                && next <= count
                && (length > 0 || count == 0),
            "InvalidResponse"
        );
        Ok(next)
    }
}

pub fn route_index(path: &[String], here: &str, previous: &str) -> Result<usize> {
    ensure!(
        (2..=4).contains(&path.len())
            && path
                .iter()
                .enumerate()
                .all(|(i, h)| fingerprint_valid(h) && !path[..i].contains(h)),
        "InvalidFrame"
    );
    let index = path
        .iter()
        .position(|p| p == here)
        .ok_or_else(|| anyhow::anyhow!("InvalidFrame"))?;
    ensure!(index > 0 && path[index - 1] == previous, "InvalidFrame");
    Ok(index)
}
