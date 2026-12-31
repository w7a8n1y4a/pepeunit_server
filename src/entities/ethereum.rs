use chrono::{DateTime, Utc};
use num_bigint::BigUint;
use sha3::{Digest, Keccak256};

pub const MAINNET: i64 = 1;

pub fn rpc_host(value: &str) -> Option<String> {
    let endpoint = url::Url::parse(value.trim()).ok()?;
    if !matches!(endpoint.scheme(), "https" | "http") {
        return None;
    }
    let host = match endpoint.host()? {
        url::Host::Domain(name) => name.trim_end_matches('.').to_ascii_lowercase(),
        url::Host::Ipv4(ip) => ip.to_string(),
        url::Host::Ipv6(ip) => std::net::IpAddr::V6(ip).to_canonical().to_string(),
    };
    (!host.is_empty()).then_some(host)
}

pub fn normalize_address(value: &str) -> Option<String> {
    let digits = value.trim().strip_prefix("0x")?;
    if digits.len() != 40
        || !digits.bytes().all(|c| c.is_ascii_hexdigit())
        || digits.bytes().all(|c| c == b'0')
    {
        return None;
    }
    let lower = digits.to_ascii_lowercase();
    if lower != digits && digits.bytes().any(|c| c.is_ascii_lowercase()) {
        let checksum = Keccak256::digest(lower.as_bytes());
        for (i, c) in digits.bytes().enumerate() {
            let bit = if i % 2 == 0 { 0x80 } else { 0x08 };
            if c.is_ascii_alphabetic() && c.is_ascii_uppercase() != (checksum[i / 2] & bit != 0) {
                return None;
            }
        }
    }
    Some(format!("0x{lower}"))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlockRef {
    pub number: i64,
    pub hash: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Transfer {
    pub tx_hash: String,
    pub from_address: String,
    pub amount_wei: BigUint,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DepositBlock {
    pub block: BlockRef,
    pub parent_hash: String,
    pub timestamp: DateTime<Utc>,
    pub transfers: Vec<Transfer>,
}

pub struct DepositScan {
    pub address: String,
    pub endpoints: Vec<String>,
    pub started_at: DateTime<Utc>,
    pub cursor: Option<BlockRef>,
}
