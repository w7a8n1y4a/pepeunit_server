mod size;

use std::fmt::{self, Write};

use serde_json::{Map, Value};

use super::{
    literal::{LiteralError, ManifestLiteral},
    manifest::Manifest,
};

pub use size::EnvironmentSize;

pub struct DeviceEnvironment(pub Map<String, Value>);

pub enum RuntimeVariable {
    Domain,
    HttpType,
    AppPrefix,
    ApiPrefix,
    MqttHost,
    MqttPort,
    AuthToken,
    MqttKeepalive,
    StateSendInterval,
    CommitVersion,
    SigningKey,
    EncryptionKey,
}

impl RuntimeVariable {
    pub fn name(self) -> &'static str {
        match self {
            Self::Domain => "PU_DOMAIN",
            Self::HttpType => "PU_HTTP_TYPE",
            Self::AppPrefix => "PU_APP_PREFIX",
            Self::ApiPrefix => "PU_API_ACTUAL_PREFIX",
            Self::MqttHost => "PU_MQTT_HOST",
            Self::MqttPort => "PU_MQTT_PORT",
            Self::AuthToken => "PU_AUTH_TOKEN",
            Self::MqttKeepalive => "PU_MQTT_KEEPALIVE",
            Self::StateSendInterval => "PU_STATE_SEND_INTERVAL",
            Self::CommitVersion => "PU_COMMIT_VERSION",
            Self::SigningKey => "PU_SECRET_KEY",
            Self::EncryptionKey => "PU_ENCRYPT_KEY",
        }
    }
}

impl DeviceEnvironment {
    pub fn missing<'a>(&self, manifest: &'a Manifest) -> Vec<&'a str> {
        manifest
            .environment()
            .iter()
            .filter_map(|(name, field)| {
                (!field.optional && !self.0.contains_key(name)).then_some(name.as_str())
            })
            .collect()
    }

    pub fn validate(&self, manifest: &Manifest) -> Result<(), LiteralError> {
        for (name, field) in manifest.environment() {
            if let Some(value) = self.0.get(name) {
                ManifestLiteral::json(field, value)?;
            }
        }
        Ok(())
    }

    fn value(value: &Value) -> String {
        match value {
            Value::String(text) if text.is_empty() => String::new(),
            Value::String(text) if Self::plain_string(text) => text.clone(),
            Value::Array(_) | Value::Object(_) => format!("'{}'", Self::escaped(value)),
            _ => value.to_string(),
        }
    }

    fn escaped(value: &Value) -> String {
        value.to_string().replace('\\', "\\\\").replace('\'', "\\'")
    }

    fn plain_string(text: &str) -> bool {
        text.chars()
            .all(|ch| ch.is_alphanumeric() || "_@%+:,./=-".contains(ch))
            && !matches!(text, "NaN" | "Infinity" | "-Infinity")
            && serde_json::from_str::<Value>(text).is_err()
    }
}

impl fmt::Display for DeviceEnvironment {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (name, value) in &self.0 {
            write!(output, "{name}=")?;
            output.write_str(&Self::value(value))?;
            output.write_char('\n')?;
        }
        Ok(())
    }
}
