mod size;

use std::fmt::{self, Write};

use serde_json::{Map, Value};

use super::{
    literal::{LiteralError, LiteralProblem, ManifestLiteral},
    manifest::Manifest,
    payload::{Field, FieldKind},
};

pub use size::EnvironmentSize;

pub struct DeviceEnvironment(pub Map<String, Value>);

pub enum RuntimeVariable {
    Domain,
    HttpType,
    MqttHost,
    MqttPort,
    AuthToken,
    MqttKeepalive,
    StateSendInterval,
    TagVersion,
    SigningKey,
    EncryptionKey,
}

impl RuntimeVariable {
    pub fn name(self) -> &'static str {
        match self {
            Self::Domain => "PU_DOMAIN",
            Self::HttpType => "PU_HTTP_TYPE",
            Self::MqttHost => "PU_MQTT_HOST",
            Self::MqttPort => "PU_MQTT_PORT",
            Self::AuthToken => "PU_AUTH_TOKEN",
            Self::MqttKeepalive => "PU_MQTT_KEEPALIVE",
            Self::StateSendInterval => "PU_STATE_SEND_INTERVAL",
            Self::TagVersion => "PU_TAG_VERSION",
            Self::SigningKey => "PU_SECRET_KEY",
            Self::EncryptionKey => "PU_ENCRYPT_KEY",
        }
    }
}

impl DeviceEnvironment {
    pub fn defaults(manifest: &Manifest) -> Self {
        Self(
            manifest
                .environment()
                .iter()
                .filter_map(|(name, field)| {
                    Self::default_value(field).map(|value| (name.clone(), value))
                })
                .collect(),
        )
    }

    pub fn for_editor(mut self, manifest: &Manifest) -> Self {
        Self(
            manifest
                .environment()
                .iter()
                .map(|(name, field)| {
                    let value = self
                        .0
                        .swap_remove(name)
                        .unwrap_or_else(|| Self::placeholder(field));
                    (name.clone(), value)
                })
                .collect(),
        )
    }

    pub fn apply_edits(
        &mut self,
        manifest: &Manifest,
        edits: Map<String, Value>,
    ) -> Result<(), LiteralError> {
        for (name, value) in edits {
            let Some(field) = manifest.environment().get(&name) else {
                return Err(LiteralError::new(LiteralProblem::Unknown).at(name.as_str()));
            };
            if Self::is_unset(field, &value, self.0.get(&name)) {
                self.0.shift_remove(&name);
            } else {
                ManifestLiteral::json(field, &value).map_err(|error| error.at(name.as_str()))?;
                self.0.insert(name, value);
            }
        }
        Ok(())
    }

    fn default_value(field: &Field) -> Option<Value> {
        field.default.clone().or_else(|| {
            if field.nullable {
                Some(Value::Null)
            } else if field.optional && field.kind == FieldKind::String {
                let empty = Value::String(String::new());
                ManifestLiteral::json(field, &empty).ok().map(|()| empty)
            } else {
                None
            }
        })
    }

    fn placeholder(field: &Field) -> Value {
        if field.kind == FieldKind::String && !field.nullable {
            Value::String(String::new())
        } else {
            Value::Null
        }
    }

    fn is_unset(field: &Field, value: &Value, current: Option<&Value>) -> bool {
        if field.default.is_some() || *value != Self::placeholder(field) {
            return false;
        }
        if field.optional {
            return ManifestLiteral::json(field, value).is_err();
        }
        field.kind == FieldKind::String && !field.nullable && current != Some(value)
    }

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
                ManifestLiteral::json(field, value).map_err(|error| error.at(name.as_str()))?;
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

impl DeviceEnvironment {
    pub fn from_file(text: &str) -> Option<Self> {
        let mut values = Map::new();
        for line in text.lines() {
            let (name, raw) = line.split_once('=')?;
            let value = if let Some(quoted) = raw.strip_prefix('\'') {
                let mut decoded = String::new();
                let mut chars = quoted.strip_suffix('\'')?.chars();
                while let Some(c) = chars.next() {
                    decoded.push(if c == '\\' { chars.next()? } else { c });
                }
                ManifestLiteral::parse_json(&decoded).ok()?
            } else {
                ManifestLiteral::parse_json(raw).unwrap_or_else(|_| Value::String(raw.into()))
            };
            if name.is_empty()
                || Self::value(&value) != raw
                || values.insert(name.into(), value).is_some()
            {
                return None;
            }
        }
        let env = Self(values);
        for var in [RuntimeVariable::Domain, RuntimeVariable::AuthToken] {
            if env.0.get(var.name())?.as_str()?.trim().is_empty() {
                return None;
            }
        }
        Some(env)
    }
}
