use serde::{Deserialize, Serialize};

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UnitTelemetry {
    pub pu_tag_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time: Option<StateTime>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory: Option<StateMemory>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<StateNetwork>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu: Option<StateCpu>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StateTime {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uptime: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_datetime: Option<u64>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StateMemory {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ram_free: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ram_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flash_free: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flash_size: Option<u64>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StateNetwork {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ip: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub netmask: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gateway: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StateCpu {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub frequency: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cores: Option<u64>,
}

impl UnitTelemetry {
    pub fn from_stored_report(report: &str) -> Option<Self> {
        if !report.trim_start().starts_with('{') {
            return None;
        }
        serde_json::from_str(report).ok()
    }
}
