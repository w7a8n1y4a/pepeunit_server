use std::collections::BTreeMap;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Number, Value};
use thiserror::Error;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FieldKind {
    Int,
    Float,
    Bool,
    String,
    Bytes,
    Object,
    Array,
    Any,
}

impl FieldKind {
    pub fn numeric(self) -> bool {
        matches!(self, Self::Int | Self::Float)
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Int => "int",
            Self::Float => "float",
            Self::Bool => "bool",
            Self::String => "string",
            Self::Bytes => "bytes",
            Self::Object => "object",
            Self::Array => "array",
            Self::Any => "any",
        }
    }

    fn number(self, value: &Number) -> Option<Numeric> {
        match self {
            Self::Int => value.as_i64().map(Numeric::Integer),
            Self::Float => value
                .as_f64()
                .filter(|value| value.is_finite())
                .map(Numeric::Float),
            _ => None,
        }
    }

    pub(super) fn compare_numbers(
        self,
        left: &Number,
        right: &Number,
    ) -> Option<std::cmp::Ordering> {
        Some(self.number(left)?.compare(left, right, self.number(right)?))
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Codec {
    Json,
    Utf8,
    Raw,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Routing {
    Broadcast,
    SelectedLink,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum StringFormat {
    Uuid,
    #[serde(other)]
    Other,
}

pub type Fields = BTreeMap<String, Field>;

#[derive(Debug, Deserialize, Serialize)]
pub struct Field {
    #[serde(rename = "type")]
    pub kind: FieldKind,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub nullable: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub optional: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub extra: bool,
    #[serde(default, skip_serializing)]
    pub secret: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<StringFormat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<Number>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<Number>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_items: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_items: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_length: Option<u64>,
    #[serde(rename = "enum")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub choices: Option<Vec<Value>>,
    #[serde(default, skip_serializing, deserialize_with = "explicit_json")]
    pub default: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fields: Option<Fields>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variants: Option<BTreeMap<String, Fields>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub items: Option<Box<Field>>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Declaration {
    #[serde(flatten)]
    pub field: Field,
    pub codec: Codec,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub routing: Option<Routing>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub qos: Option<u8>,
    #[serde(skip)]
    pub example_payloads: indexmap::IndexMap<String, String>,
}

#[derive(Debug)]
pub enum Payload {
    Json(Value),
    Text(String),
    Raw(Bytes),
}

#[derive(Debug, Error)]
#[error("{0}")]
pub struct Rejection(pub String);

impl Rejection {
    pub fn field(name: &str, reason: Self) -> Self {
        Self(format!("field {name:?}: {reason}"))
    }

    pub fn item(index: usize, reason: Self) -> Self {
        Self(format!("item {index}: {reason}"))
    }
}

impl Declaration {
    pub fn decode(&self, wire: &Bytes) -> Result<Payload, Rejection> {
        let value = match self.codec {
            Codec::Json => {
                let mut value: Value = serde_json::from_slice(wire).map_err(|error| {
                    let line = error.line().saturating_sub(1);
                    let line_offset = wire
                        .split_inclusive(|byte| *byte == b'\n')
                        .take(line)
                        .map(<[u8]>::len)
                        .sum::<usize>();
                    let offset = line_offset + error.column().saturating_sub(1);
                    Rejection(format!("invalid JSON payload at byte {offset}"))
                })?;
                Payload::normalize_numbers(&mut value)?;
                value.sort_all_objects();
                Payload::Json(value)
            }
            Codec::Utf8 => {
                let text = std::str::from_utf8(wire)
                    .ok()
                    .filter(|text| !text.contains('\0'))
                    .ok_or_else(|| Rejection("payload must be UTF-8 text without NUL".into()))?;
                Payload::Text(text.to_owned())
            }
            Codec::Raw => Payload::Raw(wire.clone()),
        };
        self.validate(&value)?;
        Ok(value)
    }

    pub fn encode(&self, value: Payload) -> Result<Bytes, Rejection> {
        self.validate(&value)?;
        match (self.codec, value) {
            (Codec::Json, Payload::Json(mut value)) => {
                value.sort_all_objects();
                Ok(Bytes::from(value.to_string()))
            }
            (Codec::Json, Payload::Text(text)) => Ok(Bytes::from(Value::String(text).to_string())),
            (Codec::Utf8, Payload::Json(Value::String(text)) | Payload::Text(text))
                if !text.contains('\0') =>
            {
                Ok(Bytes::from(text))
            }
            (Codec::Utf8, _) => Err(Rejection("payload must be UTF-8 text without NUL".into())),
            (Codec::Raw, Payload::Raw(wire)) => Ok(wire),
            (Codec::Raw, _) => Err(Rejection("raw payload requires bytes".into())),
            (Codec::Json, Payload::Raw(_)) => Err(Rejection("raw payload requires bytes".into())),
        }
    }

    pub fn encode_example(&self, value: Value) -> Result<String, Rejection> {
        if self.codec == Codec::Raw {
            let text = value
                .as_str()
                .ok_or_else(|| Rejection("Expected a Base64 string".into()))?;
            let bytes = STANDARD
                .decode(text)
                .map_err(|_| Rejection("Expected valid Base64".into()))?;
            self.validate(&Payload::Raw(bytes.into()))?;
            return Ok(text.to_owned());
        }

        let wire = self.encode(Payload::Json(value))?;
        std::str::from_utf8(&wire)
            .map(str::to_owned)
            .map_err(|_| Rejection("Expected a UTF-8 example payload".into()))
    }

    fn validate(&self, value: &Payload) -> Result<(), Rejection> {
        match value {
            Payload::Json(value) => self.field.validate_json(value),
            Payload::Text(text) if self.field.kind == FieldKind::String => {
                self.field.validate_text(text)
            }
            Payload::Raw(wire) if self.field.kind == FieldKind::Bytes => {
                self.field.validate_bytes(wire.len())
            }
            _ => Err(self.field.type_mismatch()),
        }
    }
}

fn explicit_json<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

impl Payload {
    pub(super) fn normalize_numbers(value: &mut Value) -> Result<(), Rejection> {
        match value {
            Value::Number(number) if number.as_str() == "-0" => *number = Number::from(0),
            Value::Number(number) if Self::float_number(number) => {
                let value = number
                    .as_f64()
                    .ok_or_else(|| Rejection("JSON numbers must be finite".into()))?;
                *number = Self::format_float(value)
                    .parse()
                    .map_err(|_| Rejection("JSON numbers must be finite".into()))?;
            }
            Value::Array(items) => {
                for item in items {
                    Self::normalize_numbers(item)?;
                }
            }
            Value::Object(fields) => {
                for value in fields.values_mut() {
                    Self::normalize_numbers(value)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub fn float_number(number: &Number) -> bool {
        number.as_str().contains(['.', 'e', 'E'])
    }

    pub fn format_float(value: f64) -> String {
        let magnitude = value.abs();
        if magnitude >= 1e16 || (magnitude != 0.0 && magnitude < 1e-4) {
            let scientific = format!("{value:e}");
            if let Some((digits, exponent)) = scientific.split_once('e')
                && let Ok(exponent) = exponent.parse::<i32>()
            {
                return format!("{digits}e{exponent:+03}");
            }
            return scientific;
        }
        let mut decimal = value.to_string();
        if !decimal.contains('.') {
            decimal.push_str(".0");
        }
        decimal
    }
}

impl Field {
    pub const ACTION: &str = "action";

    pub fn object_fields(&self, action: Option<&str>) -> Option<&Fields> {
        match &self.variants {
            Some(variants) => variants.get(action?),
            None => self.fields.as_ref(),
        }
    }

    pub fn validate_json(&self, value: &Value) -> Result<(), Rejection> {
        if value.is_null() && self.kind != FieldKind::Any {
            return if self.nullable {
                Ok(())
            } else {
                Err(Rejection("null requires nullable: true".into()))
            };
        }
        match (self.kind, value) {
            (FieldKind::Int | FieldKind::Float, Value::Number(number)) => {
                self.validate_number(number)
            }
            (FieldKind::Bool, Value::Bool(_)) => self.validate_choice(value),
            (FieldKind::String, Value::String(text)) => {
                self.validate_text(text)?;
                Ok(())
            }
            (FieldKind::Object, Value::Object(object)) => self.validate_object(object),
            (FieldKind::Array, Value::Array(items)) => self.validate_array(items),
            (FieldKind::Any, value) => match self.max_bytes {
                Some(_) => self.validate_bytes(value.to_string().len()),
                None => Ok(()),
            },
            _ => Err(self.type_mismatch()),
        }
    }

    fn validate_object(&self, object: &serde_json::Map<String, Value>) -> Result<(), Rejection> {
        let action = object.get(Self::ACTION).and_then(Value::as_str);
        let fields = self.object_fields(action);
        let variants = self.variants.is_some();
        if variants && fields.is_none() {
            return Err(Rejection(format!(
                "field {:?} must select a declared variant",
                Self::ACTION
            )));
        }
        for (name, child) in fields.into_iter().flatten() {
            match object.get(name) {
                Some(value) => child
                    .validate_json(value)
                    .map_err(|reason| Rejection::field(name, reason))?,
                None if !child.optional => {
                    return Err(Rejection(format!("required field {name:?} is missing")));
                }
                None => {}
            }
        }
        if variants || !self.extra {
            for name in object.keys() {
                if !(variants && name == Self::ACTION)
                    && !fields.is_some_and(|fields| fields.contains_key(name))
                {
                    return Err(Rejection(format!("unexpected field {name:?}")));
                }
            }
        }
        Ok(())
    }

    fn validate_array(&self, items: &[Value]) -> Result<(), Rejection> {
        let count = items.len() as u64;
        if self.min_items.is_some_and(|min| count < min) {
            return Err(Rejection("array length violates min_items".into()));
        }
        if self.max_items.is_some_and(|max| count > max) {
            return Err(Rejection("array length violates max_items".into()));
        }
        let item = self
            .items
            .as_ref()
            .ok_or_else(|| Rejection("invalid array items schema".into()))?;
        for (index, value) in items.iter().enumerate() {
            item.validate_json(value)
                .map_err(|reason| Rejection::item(index, reason))?;
        }
        Ok(())
    }

    fn validate_number(&self, number: &Number) -> Result<(), Rejection> {
        let actual = self.kind.number(number).ok_or_else(|| {
            Rejection(format!(
                "value must be a representable {}",
                self.kind.name()
            ))
        })?;
        for (name, bound, violates) in [
            ("min", &self.min, std::cmp::Ordering::Less),
            ("max", &self.max, std::cmp::Ordering::Greater),
        ] {
            let Some(raw) = bound else {
                continue;
            };
            let bound = self
                .kind
                .number(raw)
                .map(|value| (raw, value))
                .ok_or_else(|| Rejection(format!("invalid {name} in numeric schema")))?;
            if actual.compare(number, bound.0, bound.1) == violates {
                return Err(Rejection("value is outside numeric limits".into()));
            }
        }
        if let Some(choices) = &self.choices
            && !choices.iter().filter_map(Value::as_number).any(|raw| {
                self.kind
                    .number(raw)
                    .is_some_and(|value| actual.compare(number, raw, value).is_eq())
            })
        {
            return Err(Rejection("value must belong to enum".into()));
        }
        Ok(())
    }

    fn validate_text(&self, text: &str) -> Result<(), Rejection> {
        if matches!(self.format, Some(StringFormat::Uuid)) && Uuid::try_parse(text).is_err() {
            return Err(Rejection("value must be a UUID".into()));
        }
        self.validate_bytes(text.len())?;
        if self
            .max_length
            .is_some_and(|limit| text.chars().count() as u64 > limit)
        {
            return Err(Rejection("value exceeds max_length".into()));
        }
        if self
            .choices
            .as_ref()
            .is_some_and(|choices| !choices.iter().any(|item| item.as_str() == Some(text)))
        {
            return Err(Rejection("value must belong to enum".into()));
        }
        Ok(())
    }

    fn validate_choice(&self, value: &Value) -> Result<(), Rejection> {
        if self
            .choices
            .as_ref()
            .is_some_and(|choices| !choices.contains(value))
        {
            return Err(Rejection("value must belong to enum".into()));
        }
        Ok(())
    }

    fn validate_bytes(&self, size: usize) -> Result<(), Rejection> {
        if self.max_bytes.is_some_and(|limit| size as u64 > limit) {
            return Err(Rejection("value exceeds max_bytes".into()));
        }
        Ok(())
    }

    fn type_mismatch(&self) -> Rejection {
        Rejection(format!("value must have type {}", self.kind.name()))
    }
}

#[derive(Clone, Copy)]
enum Numeric {
    Integer(i64),
    Float(f64),
}

impl Numeric {
    fn compare(self, raw: &Number, other_raw: &Number, other: Self) -> std::cmp::Ordering {
        use num_bigint::BigInt;
        use num_rational::BigRational;
        use std::cmp::Ordering;

        match (self, other) {
            (Self::Integer(left), Self::Integer(right)) => left.cmp(&right),
            (Self::Float(left), Self::Float(right)) => {
                let order = left.partial_cmp(&right).unwrap_or(Ordering::Equal);
                if !order.is_eq() || left.abs() < (1_u64 << f64::MANTISSA_DIGITS) as f64 {
                    return order;
                }
                let exact = |raw: &Number, rounded| {
                    if !Payload::float_number(raw)
                        && let Ok(integer) = raw.as_str().parse::<BigInt>()
                    {
                        return Some(BigRational::from_integer(integer));
                    }
                    BigRational::from_float(rounded)
                };
                exact(raw, left).cmp(&exact(other_raw, right))
            }
            _ => Ordering::Equal,
        }
    }
}
