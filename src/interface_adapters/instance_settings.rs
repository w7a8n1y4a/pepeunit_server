use anyhow::{Context, Result};
use num_bigint::BigInt;
use regex::{Regex, RegexBuilder};
use serde_json::Value;

use crate::entities::identity::MAX_USER_SESSION_SECONDS;
use crate::entities::instances::RuntimePublicSettings;
use crate::entities::instances::settings::InstanceSettings;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::instances::manage::{InstanceSettingsChanges, InstanceSettingsPatch};

#[derive(Clone, Copy)]
pub enum SettingKind {
    Integer(i64, i64),
    Decimal(f64, f64),
    Boolean,
    RpcUrls,
    Text(usize, TextRule),
    Choice(&'static [&'static str]),
}

#[derive(Clone, Copy)]
pub enum TextRule {
    Plain,
    Email,
    TelegramToken,
    CountRate,
    BytesRate,
}

pub struct SettingField {
    pub name: &'static str,
    pub kind: SettingKind,
    pub nullable: bool,
}

impl SettingField {
    const fn required(name: &'static str, kind: SettingKind) -> Self {
        Self {
            name,
            kind,
            nullable: false,
        }
    }

    const fn nullable(name: &'static str, kind: SettingKind) -> Self {
        Self {
            name,
            kind,
            nullable: true,
        }
    }
}

pub struct SettingsDocuments {
    email: Regex,
    telegram_token: Regex,
    count_rate: Regex,
    bytes_rate: Regex,
}

impl SettingsDocuments {
    pub fn new() -> Result<Self> {
        Ok(Self {
            email: Regex::new(r"\A[^@\s]+@[^@\s]+\.[^@\s]+\z")?,
            telegram_token: Regex::new(r"\A\d+:[A-Za-z0-9_-]+\z")?,
            count_rate: Regex::new(r"\A[1-9]\d*(/[smh])?\z")?,
            bytes_rate: RegexBuilder::new(r"\A[1-9]\d*(?:\.\d+)?(?:KB|MB|GB|B)/[smh]\z")
                .case_insensitive(true)
                .build()?,
        })
    }

    fn validate(&self, field: &SettingField, value: &Value) -> Result<(), Fault> {
        let invalid =
            |message: String| Fault::instance_invalid(ErrorCode::InstanceSettingsInvalid, message);
        if field.nullable && value.is_null() {
            return Ok(());
        }
        match field.kind {
            SettingKind::RpcUrls => value
                .as_array()
                .filter(|a| {
                    a.len() <= 32
                        && a.iter()
                            .all(|v| v.as_str().is_some_and(|s| s.len() <= 2048))
                })
                .map(|_| ())
                .ok_or_else(|| invalid("Expected a list of RPC URLs".into())),
            SettingKind::Integer(min, max) => {
                let parsed = value
                    .as_number()
                    .and_then(|number| number.as_str().parse::<BigInt>().ok())
                    .ok_or_else(|| invalid("Input should be a valid integer".into()))?;
                Self::range(&parsed, &BigInt::from(min), &BigInt::from(max), min, max)
            }
            SettingKind::Decimal(min, max) => {
                let parsed = value
                    .as_f64()
                    .filter(|value| value.is_finite())
                    .ok_or_else(|| invalid("Input should be a valid number".into()))?;
                Self::range(&parsed, &min, &max, min, max)
            }
            SettingKind::Boolean => value
                .as_bool()
                .map(|_| ())
                .ok_or_else(|| invalid("Input should be a valid boolean".into())),
            SettingKind::Text(limit, rule) => {
                let text = value
                    .as_str()
                    .ok_or_else(|| invalid("Input should be a valid string".into()))?;
                if text.chars().count() > limit {
                    return Err(invalid(format!(
                        "String should have at most {limit} characters"
                    )));
                }
                self.validate_text(field.name, text, rule)
            }
            SettingKind::Choice(allowed) => {
                if value
                    .as_str()
                    .is_some_and(|choice| allowed.contains(&choice))
                {
                    Ok(())
                } else {
                    Err(invalid(format!(
                        "Input should be {}",
                        Self::choices(allowed)
                    )))
                }
            }
        }
    }

    fn range<T: PartialOrd, N: std::fmt::Display>(
        value: &T,
        min: &T,
        max: &T,
        lower: N,
        upper: N,
    ) -> Result<(), Fault> {
        if value < min {
            return Err(Fault::instance_invalid(
                ErrorCode::InstanceSettingsInvalid,
                format!("Input should be greater than or equal to {lower}"),
            ));
        }
        if value > max {
            return Err(Fault::instance_invalid(
                ErrorCode::InstanceSettingsInvalid,
                format!("Input should be less than or equal to {upper}"),
            ));
        }
        Ok(())
    }

    fn validate_text(&self, field: &str, value: &str, rule: TextRule) -> Result<(), Fault> {
        let (code, message) = match rule {
            TextRule::Email if !value.is_empty() && !self.email.is_match(value) => (
                ErrorCode::InstanceSettingsEmailInvalid,
                "pu_instance_owner_email must be a valid email or empty".into(),
            ),
            TextRule::TelegramToken
                if !value.is_empty() && !self.telegram_token.is_match(value) =>
            {
                (
                    ErrorCode::InstanceSettingsTelegramTokenInvalid,
                    "pu_telegram_token must look like '123456:ABC-def' or be empty".into(),
                )
            }
            TextRule::CountRate if !self.count_rate.is_match(value) => (
                ErrorCode::InstanceSettingsCountRateInvalid,
                format!("{field} must look like '20/s' or '20/m'"),
            ),
            TextRule::BytesRate if !self.bytes_rate.is_match(value) => (
                ErrorCode::InstanceSettingsBytesRateInvalid,
                "pu_mqtt_client_max_bytes_rate must look like '1MB/s'".into(),
            ),
            _ => return Ok(()),
        };
        Err(Fault::instance_invalid(code, message))
    }

    pub fn choices(allowed: &[&str]) -> String {
        let Some((last, preceding)) = allowed.split_last() else {
            return String::new();
        };
        let first = preceding
            .iter()
            .map(|item| format!("'{item}'"))
            .collect::<Vec<_>>();
        if first.is_empty() {
            return format!("'{last}'");
        }
        format!("{} or '{last}'", first.join(", "))
    }
}

impl InstanceSettingsPatch for SettingsDocuments {
    fn apply(
        &self,
        current: &InstanceSettings,
        changes: InstanceSettingsChanges,
    ) -> Result<InstanceSettings, ApplicationError> {
        let mut current =
            serde_json::to_value(current).context("Encode current instance settings")?;
        let data = current
            .as_object_mut()
            .context("Instance settings are not a JSON object")?;
        data.extend(changes.0);
        for setting in SettingField::ALL {
            let value = data
                .get(setting.name)
                .context("Instance setting missing from the snapshot")?;
            self.validate(setting, value)?;
        }
        Ok(serde_json::from_value(current).context("Decode updated instance settings")?)
    }
}

impl SettingField {
    pub const ALL: &[Self] = &[
        Self::required(
            "pu_http_limit_mode",
            SettingKind::Choice(crate::entities::instances::http_limits::HttpLimitMode::VALUES),
        ),
        Self::required("pu_http_global_rps", SettingKind::Integer(1, 100000)),
        Self::required("pu_http_anonymous_rps", SettingKind::Integer(1, 100000)),
        Self::required("pu_http_agent_rps", SettingKind::Integer(1, 100000)),
        Self::required(
            "pu_datapipe_buffer_flush_interval",
            SettingKind::Integer(1, 3600),
        ),
        Self::required(
            "pu_datapipe_buffer_max_size",
            SettingKind::Integer(1, 1000000),
        ),
        Self::required(
            "pu_datapipe_config_sync_interval",
            SettingKind::Integer(1, 86400),
        ),
        Self::required(
            "pu_datapipe_default_last_value_enable",
            SettingKind::Boolean,
        ),
        Self::required(
            "pu_datapipe_limit_unit_io_per_one_panel",
            SettingKind::Integer(1, 32),
        ),
        Self::required("pu_datapipe_mqtt_keepalive", SettingKind::Integer(1, 600)),
        Self::required(
            "pu_datapipe_nrecords_cleanup_interval",
            SettingKind::Integer(1, 604800),
        ),
        Self::required("pu_ff_datapipe_enable", SettingKind::Boolean),
        Self::required("pu_ff_federation_enable", SettingKind::Boolean),
        Self::required("pu_ff_billing_enable", SettingKind::Boolean),
        Self::required("pu_ff_registration_enable", SettingKind::Boolean),
        Self::required(
            "pu_billing_resource_price",
            SettingKind::Text(78, TextRule::Plain),
        ),
        Self::required(
            "pu_billing_daily_bonus_credits",
            SettingKind::Text(78, TextRule::Plain),
        ),
        Self::nullable(
            "pu_billing_eth_address",
            SettingKind::Text(42, TextRule::Plain),
        ),
        Self::required("pu_billing_eth_rpc_urls", SettingKind::RpcUrls),
        Self::required("pu_ff_telegram_bot_enable", SettingKind::Boolean),
        Self::required(
            "pu_instance_pg_size_limit",
            SettingKind::Integer(1, i64::MAX),
        ),
        Self::required(
            "pu_instance_cc_size_limit",
            SettingKind::Integer(1, i64::MAX),
        ),
        Self::required(
            "pu_instance_network_interfaces",
            SettingKind::Text(
                InstanceSettings::NETWORK_INTERFACES_MAX_LENGTH,
                TextRule::Plain,
            ),
        ),
        Self::required(
            "pu_instance_network_speed_limit",
            SettingKind::Integer(1, i64::MAX),
        ),
        Self::required(
            "pu_instance_network_monthly_traffic_limit",
            SettingKind::Integer(1, i64::MAX),
        ),
        Self::required(
            "pu_instance_network_traffic_reset_day",
            SettingKind::Integer(1, 31),
        ),
        Self::required(
            "pu_instance_cipher_max_length",
            SettingKind::Integer(100000, 5000000),
        ),
        Self::required(
            "pu_instance_github_token_name",
            SettingKind::Text(128, TextRule::Plain),
        ),
        Self::required(
            "pu_instance_github_token_pat",
            SettingKind::Text(128, TextRule::Plain),
        ),
        Self::required(
            "pu_instance_http_connect_timeout",
            SettingKind::Decimal(1.0, 60.0),
        ),
        Self::required("pu_instance_grpc_timeout", SettingKind::Decimal(1.0, 120.0)),
        Self::required("pu_instance_unit_io_ttl", SettingKind::Decimal(1.0, 20.0)),
        Self::required(
            "pu_instance_ntp_tolerance",
            SettingKind::Decimal(0.001, 5.0),
        ),
        Self::required(
            "pu_instance_federation_publication_interval",
            SettingKind::Decimal(10800.0, 57600.0),
        ),
        Self::required("pu_instance_http_timeout", SettingKind::Decimal(1.0, 120.0)),
        Self::nullable("pu_instance_lat", SettingKind::Decimal(-90.0, 90.0)),
        Self::required(
            "pu_instance_log_format",
            SettingKind::Choice(&["json", "plain"]),
        ),
        Self::required(
            "pu_instance_log_min_level",
            SettingKind::Choice(&["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]),
        ),
        Self::nullable("pu_instance_lon", SettingKind::Decimal(-180.0, 180.0)),
        Self::required(
            "pu_instance_max_pagination_size",
            SettingKind::Integer(1, 500),
        ),
        Self::required(
            "pu_instance_max_state_size",
            SettingKind::Integer(4096, 65536),
        ),
        Self::required(
            "pu_instance_owner_email",
            SettingKind::Text(128, TextRule::Email),
        ),
        Self::required(
            "pu_instance_owner_tg",
            SettingKind::Text(128, TextRule::Plain),
        ),
        Self::required(
            "pu_instance_repo_min_interval_sync",
            SettingKind::Integer(1, 1800),
        ),
        Self::required("pu_instance_retention_days", SettingKind::Integer(1, 120)),
        Self::required(
            "pu_instance_unit_state_send_interval",
            SettingKind::Integer(1, 600),
        ),
        Self::required(
            "pu_instance_user_auth_token_expiration",
            SettingKind::Integer(600, MAX_USER_SESSION_SECONDS as i64),
        ),
        Self::required(
            "pu_instance_user_max_count",
            SettingKind::Integer(1, 1000000),
        ),
        Self::required(
            "pu_mqtt_client_max_bytes_rate",
            SettingKind::Text(64, TextRule::BytesRate),
        ),
        Self::required(
            "pu_mqtt_client_max_messages_rate",
            SettingKind::Text(64, TextRule::CountRate),
        ),
        Self::required("pu_mqtt_keepalive", SettingKind::Integer(1, 600)),
        Self::required(
            "pu_mqtt_max_client_connection_rate",
            SettingKind::Text(64, TextRule::CountRate),
        ),
        Self::required("pu_mqtt_max_client_id_len", SettingKind::Integer(1, 1024)),
        Self::required(
            "pu_mqtt_max_clients",
            SettingKind::Integer(1, RuntimePublicSettings::MAX_MQTT_CLIENTS),
        ),
        Self::required(
            "pu_mqtt_max_len_message_queue",
            SettingKind::Integer(1, 1024),
        ),
        Self::required("pu_mqtt_max_payload_size", SettingKind::Integer(1, 4096)),
        Self::required("pu_mqtt_max_qos", SettingKind::Integer(0, 2)),
        Self::required("pu_mqtt_max_topic_alias", SettingKind::Integer(0, 256)),
        Self::required("pu_mqtt_max_topic_levels", SettingKind::Integer(5, 32)),
        Self::required(
            "pu_notification_data_pipe_alert_batch",
            SettingKind::Integer(1, 1000),
        ),
        Self::required(
            "pu_notification_small_text_limit",
            SettingKind::Integer(1, 96),
        ),
        Self::required(
            "pu_notification_stream_maxlen",
            SettingKind::Integer(1, 10000),
        ),
        Self::required(
            "pu_notification_telegram_alert_text_limit",
            SettingKind::Integer(1, 4096),
        ),
        Self::required(
            "pu_notification_telegram_instance_rate",
            SettingKind::Integer(1, 30),
        ),
        Self::required(
            "pu_notification_telegram_user_interval_seconds",
            SettingKind::Decimal(1.0, 60.0),
        ),
        Self::required(
            "pu_telegram_bot_link",
            SettingKind::Text(512, TextRule::Plain),
        ),
        Self::required(
            "pu_telegram_bot_mode",
            SettingKind::Choice(&["webhook", "pooling"]),
        ),
        Self::required("pu_telegram_git_hash_length", SettingKind::Integer(1, 16)),
        Self::required(
            "pu_telegram_header_entity_length",
            SettingKind::Integer(1, 64),
        ),
        Self::required("pu_telegram_items_per_page", SettingKind::Integer(1, 20)),
        Self::required(
            "pu_telegram_proxy_url",
            SettingKind::Text(512, TextRule::Plain),
        ),
        Self::required(
            "pu_telegram_token",
            SettingKind::Text(128, TextRule::TelegramToken),
        ),
    ];
}
