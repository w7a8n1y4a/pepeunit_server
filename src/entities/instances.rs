fn registration_default() -> bool {
    true
}
pub mod dashboard;
pub mod http_limits;
pub mod monitoring;
pub mod settings;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::repositories::GitPlatform;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub enum SchemaVersion {
    #[default]
    #[serde(rename = "v1")]
    V1,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct FeatureFlags {
    #[serde(default)]
    pub pu_ff_billing_enable: bool,
    #[serde(default = "registration_default")]
    pub pu_ff_registration_enable: bool,
    pub pu_ff_datapipe_enable: bool,
    pub pu_ff_federation_enable: bool,
    pub pu_ff_telegram_bot_enable: bool,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct RuntimePublicSettings {
    pub pu_datapipe_default_last_value_enable: bool,
    pub pu_datapipe_limit_unit_io_per_one_panel: i32,
    pub pu_instance_cipher_max_length: i32,
    pub pu_instance_http_connect_timeout: f64,
    pub pu_instance_http_timeout: f64,
    pub pu_instance_max_pagination_size: i32,
    pub pu_instance_max_state_size: i32,
    pub pu_instance_repo_min_interval_sync: i32,
    pub pu_instance_retention_days: i32,
    pub pu_instance_unit_state_send_interval: i32,
    pub pu_instance_user_auth_token_expiration: i32,
    pub pu_instance_user_max_count: i32,
    pub pu_mqtt_client_max_bytes_rate: String,
    pub pu_mqtt_client_max_messages_rate: String,
    pub pu_mqtt_keepalive: i32,
    pub pu_mqtt_max_client_connection_rate: String,
    pub pu_mqtt_max_client_id_len: i32,
    pub pu_mqtt_max_clients: i32,
    pub pu_mqtt_max_len_message_queue: i32,
    pub pu_mqtt_max_payload_size: i32,
    pub pu_mqtt_max_qos: i32,
    pub pu_mqtt_max_topic_alias: i32,
    pub pu_mqtt_max_topic_levels: i32,
}

impl RuntimePublicSettings {
    pub const MQTT_MAX_INFLIGHT: u16 = 32;
    pub const MAX_MQTT_CLIENTS: i64 = 65_536;
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PublicSettings {
    #[serde(default)]
    pub is_billing_initialized: bool,
    #[serde(default)]
    pub billing_message_price_wei: Option<String>,
    #[serde(default)]
    pub billing_storage_price_wei: Option<String>,
    #[serde(default)]
    pub billing_daily_bonus_wei: Option<String>,
    #[serde(flatten)]
    pub instance: RuntimePublicSettings,
    pub pu_mqtt_host: String,
    pub pu_mqtt_secure: bool,
    pub pu_mqtt_port: i64,
    pub pu_time_window_sizes: Vec<i64>,
}

impl PublicSettings {
    pub const TIME_WINDOW_SIZES: &[u32] = &[
        60, 300, 600, 900, 1_200, 1_800, 3_600, 7_200, 10_800, 14_400, 21_600, 28_800, 43_200,
        86_400,
    ];
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct PublicMetrics {
    pub user_count: i64,
    pub repo_count: i64,
    pub unit_count: i64,
    pub unit_io_count: i64,
    pub link_count: i64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PublicContacts {
    pub email: String,
    pub telegram: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct InstanceState {
    pub instance_datetime: DateTime<Utc>,
    pub last_successful_start_datetime: Option<DateTime<Utc>>,
    pub integration_tests_datetime: Option<DateTime<Utc>>,
    pub integration_tests_status: Option<IntegrationTestsStatus>,
    pub integration_tests_success_percentage: Option<f64>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum IntegrationTestsStatus {
    Running,
    Success,
    Warning,
    Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationStatus {
    Running,
    Success,
    Error,
}

impl OperationStatus {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "Running" => Some(Self::Running),
            "Success" => Some(Self::Success),
            "Error" => Some(Self::Error),
            _ => None,
        }
    }

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Running => "Running",
            Self::Success => "Success",
            Self::Error => "Error",
        }
    }
}

#[derive(Clone, Copy)]
pub enum OperationType {
    ApiE2e,
    Reboot,
}

impl OperationType {
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::ApiE2e => "IntegrationTests",
            Self::Reboot => "RebootInstance",
        }
    }
}

pub struct PublishedOperation {
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub status: OperationStatus,
    pub result: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CurrentInstance {
    #[serde(default)]
    pub schema_version: SchemaVersion,
    pub version: String,
    pub license: String,
    pub swagger: String,
    #[serde(skip_serializing, default)]
    pub telegram_bot: String,
    pub feature_flags: FeatureFlags,
    pub settings: PublicSettings,
    pub state: InstanceState,
    pub metrics: PublicMetrics,
    pub contacts: PublicContacts,
    pub icon_uuid: Uuid,
    #[serde(default)]
    pub image_bin: String,
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PublicRepository {
    pub url: String,
    pub platform: GitPlatform,
}
