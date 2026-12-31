use serde::{Deserialize, Deserializer, Serialize};
use uuid::Uuid;

use super::{FeatureFlags, RuntimePublicSettings, http_limits::HttpLimits};
use crate::entities::shared::error_code::ErrorCode;

#[derive(Deserialize, Serialize)]
pub struct InstanceSettings {
    icon_uuid: Uuid,
    #[serde(default = "zero_wei")]
    pu_billing_resource_price: String,
    #[serde(default = "zero_wei")]
    pu_billing_daily_bonus_credits: String,
    pu_billing_eth_address: Option<String>,
    #[serde(default)]
    pu_billing_eth_rpc_urls: Vec<String>,
    pu_billing_calibrated_ops_per_second: Option<i64>,
    pu_billing_calibrated_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(flatten)]
    feature_flags: FeatureFlags,
    #[serde(flatten)]
    public: RuntimePublicSettings,
    #[serde(flatten, default)]
    http_limits: HttpLimits,
    pu_instance_grpc_timeout: f64,
    pu_instance_unit_io_ttl: f64,
    pu_instance_ntp_tolerance: f64,
    pu_instance_federation_publication_interval: f64,
    pu_datapipe_buffer_flush_interval: i32,
    pu_datapipe_buffer_max_size: i32,
    pu_datapipe_config_sync_interval: i32,
    pu_datapipe_mqtt_keepalive: i32,
    pu_datapipe_nrecords_cleanup_interval: i32,
    pu_instance_pg_size_limit: i64,
    pu_instance_cc_size_limit: i64,
    pu_instance_network_interfaces: String,
    pu_instance_network_speed_limit: i64,
    pu_instance_network_monthly_traffic_limit: i64,
    pu_instance_network_traffic_reset_day: i32,
    pu_instance_github_token_name: String,
    pu_instance_github_token_pat: String,
    pu_instance_lat: Option<f64>,
    #[serde(deserialize_with = "LogFormat::read")]
    pu_instance_log_format: LogFormat,
    #[serde(deserialize_with = "LogLevel::read")]
    pu_instance_log_min_level: LogLevel,
    pu_instance_lon: Option<f64>,
    pu_instance_owner_email: String,
    pu_instance_owner_tg: String,
    pu_notification_data_pipe_alert_batch: i32,
    pu_notification_small_text_limit: i32,
    pu_notification_stream_maxlen: i32,
    pu_notification_telegram_alert_text_limit: i32,
    pu_notification_telegram_instance_rate: i32,
    pu_notification_telegram_user_interval_seconds: f64,
    pu_telegram_bot_link: String,
    pu_telegram_bot_mode: TelegramMode,
    pu_telegram_git_hash_length: i32,
    pu_telegram_header_entity_length: i32,
    pu_telegram_items_per_page: i32,
    pu_telegram_proxy_url: String,
    pu_telegram_token: String,
}

fn zero_wei() -> String {
    "0".into()
}

impl InstanceSettings {
    pub fn billing_enabled(&self) -> bool {
        self.feature_flags.pu_ff_billing_enable
    }
    pub fn billing_terms_worsen(&self, before: &Self) -> bool {
        let n = |s: &str| s.parse::<num_bigint::BigUint>().unwrap_or_default();
        let capacity =
            |s: &Self| s.pu_instance_pg_size_limit as u128 + s.pu_instance_cc_size_limit as u128;
        n(&self.pu_billing_daily_bonus_credits) < n(&before.pu_billing_daily_bonus_credits)
            || n(&self.pu_billing_resource_price) > n(&before.pu_billing_resource_price)
            || n(&self.pu_billing_resource_price) * capacity(before)
                > n(&before.pu_billing_resource_price) * capacity(self)
    }

    pub const NETWORK_INTERFACES_MAX_LENGTH: usize = 512;

    pub fn http_limits(&self) -> &HttpLimits {
        &self.http_limits
    }

    pub fn default_last_value_enabled(&self) -> bool {
        self.public.pu_datapipe_default_last_value_enable
    }

    pub fn normalize(&mut self) -> Result<(), (ErrorCode, String)> {
        const HTTP: &[&str] = &["http", "https"];
        const PROXY: &[&str] = &["http", "https", "socks5", "socks5h"];

        let invalid = |msg: &str| (ErrorCode::InstanceSettingsInvalid, msg.to_owned());
        for v in [
            &self.pu_billing_resource_price,
            &self.pu_billing_daily_bonus_credits,
        ] {
            if !crate::entities::billing::valid_wei(v) {
                return Err(invalid("Expected a non-negative integer amount in wei"));
            }
        }
        if let Some(address) = &self.pu_billing_eth_address {
            self.pu_billing_eth_address = Some(
                crate::entities::ethereum::normalize_address(address)
                    .ok_or_else(|| invalid("Invalid instance Ethereum address"))?,
            );
        }
        let mut rpc_hosts = std::collections::HashSet::new();
        for address in &mut self.pu_billing_eth_rpc_urls {
            *address = address.trim().to_owned();
            Self::require_url(address, HTTP, "pu_billing_eth_rpc_urls")?;
            if address.contains(char::is_whitespace) {
                return Err(invalid("Expected one Ethereum RPC URL per entry"));
            }
            rpc_hosts.insert(
                crate::entities::ethereum::rpc_host(address)
                    .ok_or_else(|| invalid("Invalid Ethereum RPC host"))?,
            );
        }
        if self.billing_enabled() && rpc_hosts.len() < 2 {
            return Err(invalid(
                "Billing requires at least two distinct Ethereum RPC hosts",
            ));
        }
        if self
            .pu_instance_pg_size_limit
            .checked_add(self.pu_instance_cc_size_limit)
            .is_none()
        {
            return Err(invalid(
                "Combined database capacity exceeds the supported range",
            ));
        }
        if self.billing_enabled()
            && (self.pu_billing_resource_price == "0"
                || self
                    .pu_billing_calibrated_ops_per_second
                    .unwrap_or_default()
                    <= 0
                || self.pu_billing_calibrated_at.is_none()
                || self.pu_billing_eth_address.is_none()
                || self.pu_instance_pg_size_limit <= 0
                || self.pu_instance_cc_size_limit <= 0
                || self.pu_instance_network_monthly_traffic_limit <= 0
                || self.pu_instance_network_speed_limit <= 0)
        {
            return Err(invalid(
                "Billing requires calibration, positive price and capacities, an Ethereum address and RPC endpoints",
            ));
        }
        if self.feature_flags.pu_ff_telegram_bot_enable {
            Self::require_url(&self.pu_telegram_bot_link, HTTP, "pu_telegram_bot_link")?;
            if !self.pu_telegram_proxy_url.is_empty() {
                Self::require_url(&self.pu_telegram_proxy_url, PROXY, "pu_telegram_proxy_url")?;
            }
        }
        if self.pu_instance_github_token_name.is_empty()
            != self.pu_instance_github_token_pat.is_empty()
        {
            return Err((ErrorCode::InstanceSettingsGithubTokenPair, "pu_instance_github_token_name and pu_instance_github_token_pat must be set together".into()));
        }
        self.pu_instance_network_interfaces =
            parse_network_interfaces(&self.pu_instance_network_interfaces)
                .map_err(|message| (ErrorCode::InstanceSettingsInvalid, message.into()))?
                .join(",");
        self.pu_telegram_items_per_page = self
            .pu_telegram_items_per_page
            .min(self.public.pu_instance_max_pagination_size);
        Ok(())
    }

    fn require_url(value: &str, schemes: &[&str], name: &str) -> Result<(), (ErrorCode, String)> {
        let value = value.trim();
        let failure = |message| Err((ErrorCode::InstanceSettingsInvalid, message));
        if value.is_empty() {
            return failure(format!("{name} must not be empty"));
        }
        if !value
            .split_once(':')
            .is_some_and(|(scheme, _)| schemes.iter().any(|item| scheme.eq_ignore_ascii_case(item)))
        {
            return failure(format!(
                "{name} must use one of schemes: {}",
                schemes.join(", ")
            ));
        }
        if !value
            .split_once(':')
            .is_some_and(|(_, rest)| rest.starts_with("//"))
            || !url::Url::parse(value).is_ok_and(|url| url.host().is_some())
        {
            return failure(format!("{name} must include a hostname"));
        }
        Ok(())
    }
}

pub(crate) fn parse_network_interfaces(value: &str) -> Result<Vec<&str>, &'static str> {
    const MAX_NAME_BYTES: usize = 15;
    const INVALID: &str = "pu_instance_network_interfaces must be empty or a comma-separated list of Linux interface names";

    if value.trim().is_empty() {
        return Ok(Vec::new());
    }
    value
        .split(',')
        .map(str::trim)
        .map(|name| {
            if name.is_empty()
                || name.len() > MAX_NAME_BYTES
                || matches!(name, "." | "..")
                || name.chars().any(|character| {
                    character.is_whitespace()
                        || character.is_control()
                        || matches!(character, '/' | ':')
                })
            {
                return Err(INVALID);
            }
            Ok(name)
        })
        .collect()
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum LogFormat {
    Json,
    Plain,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "UPPERCASE")]
enum LogLevel {
    Debug,
    Info,
    Warning,
    Error,
    Critical,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum TelegramMode {
    Webhook,
    #[serde(rename = "pooling")]
    Polling,
}

impl LogFormat {
    fn read<'de, D: Deserializer<'de>>(value: D) -> Result<Self, D::Error> {
        let value = String::deserialize(value)?.to_ascii_lowercase();
        serde_json::from_value(serde_json::Value::String(value)).map_err(serde::de::Error::custom)
    }
}

impl LogLevel {
    fn read<'de, D: Deserializer<'de>>(value: D) -> Result<Self, D::Error> {
        let value = String::deserialize(value)?.to_ascii_uppercase();
        serde_json::from_value(serde_json::Value::String(value)).map_err(serde::de::Error::custom)
    }
}
