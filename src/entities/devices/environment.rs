mod size;

use std::fmt::{self, Write};

use serde_json::{Map, Value};

use super::{
    literal::{JsonLiteralError, LiteralError, LiteralProblem, ManifestLiteral},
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
    pub fn editor_edits(
        manifest: &Manifest,
        bytes: &[u8],
    ) -> Result<Map<String, Value>, LiteralError> {
        let invalid = |line, column| {
            LiteralError::new(LiteralProblem::Syntax {
                line,
                column,
                format: ".env",
            })
        };
        let mut edits = Map::new();
        for (index, line) in bytes.split(|byte| *byte == b'\n').enumerate() {
            let syntax = |column| invalid(index + 1, column);
            let line =
                std::str::from_utf8(line).map_err(|error| syntax(error.valid_up_to() + 1))?;
            let line = line.strip_suffix('\r').unwrap_or(line);
            if let Some(position) = line
                .bytes()
                .position(|byte| byte.is_ascii_control() && byte != b'\t')
            {
                return Err(syntax(position + 1));
            }
            let assignment = line.trim_start_matches([' ', '\t']);
            if assignment.is_empty() || assignment.starts_with('#') {
                continue;
            }
            let column = line.len() - assignment.len() + 1;
            let (name, raw) = assignment.split_once('=').ok_or_else(|| syntax(column))?;
            let name = name.trim_end_matches([' ', '\t']);
            if !name.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_')
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            {
                return Err(syntax(column));
            }
            if edits.contains_key(name) {
                return Err(syntax(column).at(name));
            }
            let field = manifest
                .environment()
                .get(name)
                .ok_or_else(|| LiteralError::new(LiteralProblem::Unknown).at(name))?;
            let raw = raw.trim_start_matches([' ', '\t']);
            let value = Self::parse_value(raw.trim_end_matches([' ', '\t']), Some(field))
                .ok_or_else(|| syntax(line.len() - raw.len() + 1).at(name))?;
            edits.insert(name.to_owned(), value);
        }
        if edits.is_empty() {
            return Err(invalid(1, 1));
        }
        Ok(edits)
    }

    fn parse_value(raw: &str, field: Option<&Field>) -> Option<Value> {
        if let Some(quoted) = raw.strip_prefix('\'') {
            let mut decoded = String::new();
            let mut chars = quoted.strip_suffix('\'')?.chars();
            while let Some(c) = chars.next() {
                decoded.push(match c {
                    '\\' => match chars.next()? {
                        escaped @ ('\\' | '\'') => escaped,
                        _ => return None,
                    },
                    '\'' => return None,
                    _ => c,
                });
            }
            let value = ManifestLiteral::parse_json(&decoded).ok()?;
            return (value.is_array() || value.is_object()).then_some(value);
        }
        if raw.starts_with(['"', '[', '{']) {
            return ManifestLiteral::parse_json(raw).ok();
        }
        if raw.contains(['"', '\'']) {
            return None;
        }
        if field.is_some_and(|field| {
            field.kind == FieldKind::String && !(field.nullable && raw == "null")
        }) {
            return Some(Value::String(raw.into()));
        }
        match ManifestLiteral::parse_json(raw) {
            Ok(value) => Some(value),
            Err(JsonLiteralError::Syntax { .. }) => Some(Value::String(raw.into())),
            Err(JsonLiteralError::InvalidValue) => None,
        }
    }

    pub fn from_file(text: &str) -> Option<Self> {
        let mut values = Map::new();
        for line in text.lines() {
            let (name, raw) = line.split_once('=')?;
            let value = Self::parse_value(raw, None)?;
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
