use std::{cmp::Ordering, str::FromStr};

use num_bigint::BigInt;
use num_rational::BigRational;
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

use super::payload::{Field, FieldKind, Payload, StringFormat};

#[derive(Debug, Error)]
pub enum JsonLiteralError {
    #[error("Data UnitIO state is invalid")]
    Syntax,
    #[error("Input state must contain finite UTF-8 JSON values")]
    InvalidValue,
}

#[derive(Debug, Error)]
#[error("Value error, {0}")]
pub struct LiteralError(&'static str);

pub struct ManifestLiteral;

impl ManifestLiteral {
    pub fn parse_json(text: &str) -> Result<Value, JsonLiteralError> {
        let mut document = serde_json::from_str(text).map_err(|error| {
            if error.to_string().starts_with("recursion limit exceeded") {
                JsonLiteralError::InvalidValue
            } else {
                JsonLiteralError::Syntax
            }
        })?;
        Payload::normalize_numbers(&mut document).map_err(|_| JsonLiteralError::InvalidValue)?;
        Ok(document)
    }

    pub fn validate(field: &Field, value: &Payload) -> Result<(), LiteralError> {
        match value {
            Payload::Json(value) => Self::json(field, value),
            Payload::Text(text) => Self::json(field, &Value::String(text.clone())),
            Payload::Raw(bytes) if field.kind == FieldKind::Bytes => {
                Self::byte_limit(field, bytes.len())
            }
            Payload::Raw(_) => Err(LiteralError("Value does not match the declared type")),
        }
    }

    pub fn json(field: &Field, value: &Value) -> Result<(), LiteralError> {
        if value.is_null() && field.kind != FieldKind::Any {
            return Self::require(field.nullable, "Null requires nullable: true");
        }
        let accepted = match field.kind {
            FieldKind::Any => true,
            FieldKind::Bool => value.is_boolean(),
            FieldKind::Int => value
                .as_number()
                .is_some_and(|number| !Payload::float_number(number)),
            FieldKind::Float => value.is_number(),
            FieldKind::String => value.is_string(),
            FieldKind::Object => value.is_object(),
            FieldKind::Array => value.is_array(),
            FieldKind::Bytes => false,
        };
        Self::require(accepted, "Value does not match the declared type")?;
        if let Some(choices) = &field.choices
            && !value.is_null()
        {
            Self::require(
                choices.iter().any(|choice| Self::equivalent(value, choice)),
                "Value must belong to enum",
            )?;
        }
        match value {
            Value::Object(object) if field.kind == FieldKind::Object => {
                let variants = field.variants.is_some();
                let declared =
                    field.object_fields(object.get(Field::ACTION).and_then(Value::as_str));
                Self::require(
                    !variants || declared.is_some(),
                    "Action must select a declared variant",
                )?;
                for (name, child) in declared.into_iter().flatten() {
                    if let Some(value) = object.get(name) {
                        Self::json(child, value)?;
                    } else {
                        Self::require(child.optional, "Required field is missing")?;
                    }
                }
                Self::require(
                    field.extra
                        || object.keys().all(|name| {
                            (variants && name == Field::ACTION)
                                || declared.is_some_and(|fields| fields.contains_key(name))
                        }),
                    "Unexpected field",
                )?;
            }
            Value::Array(items) => {
                if let Some(item) = field.items.as_deref() {
                    for value in items {
                        Self::json(item, value)?;
                    }
                }
                let count = items.len() as u64;
                Self::require(
                    field.min_items.is_none_or(|min| count >= min)
                        && field.max_items.is_none_or(|max| count <= max),
                    "Value is outside item limits",
                )?;
            }
            Value::Number(_) if field.min.is_some() || field.max.is_some() => {
                let number =
                    Self::number(value).ok_or(LiteralError("Numeric values must be finite"))?;
                for (bound, fails) in [
                    (&field.min, Ordering::Less),
                    (&field.max, Ordering::Greater),
                ] {
                    if let Some(bound) = bound
                        .as_ref()
                        .and_then(|bound| Self::number(&Value::Number(bound.clone())))
                    {
                        Self::require(
                            number.cmp(&bound) != fails,
                            "Value is outside numeric limits",
                        )?;
                    }
                }
            }
            Value::String(text) => {
                Self::require(
                    field
                        .max_length
                        .is_none_or(|limit| text.chars().count() as u64 <= limit),
                    "Value exceeds max_length",
                )?;
                if field.kind != FieldKind::Any {
                    Self::byte_limit(field, text.len())?;
                }
                if matches!(field.format, Some(StringFormat::Uuid)) {
                    let text = text.to_ascii_lowercase();
                    Self::require(Uuid::try_parse(&text).is_ok(), "Value must be a UUID")?;
                }
            }
            _ => {}
        }
        if field.kind == FieldKind::Any && field.max_bytes.is_some() {
            Self::byte_limit(field, value.to_string().len())?;
        }
        Ok(())
    }

    fn require(valid: bool, reason: &'static str) -> Result<(), LiteralError> {
        if valid {
            Ok(())
        } else {
            Err(LiteralError(reason))
        }
    }

    fn byte_limit(field: &Field, size: usize) -> Result<(), LiteralError> {
        Self::require(
            field.max_bytes.is_none_or(|max| size as u64 <= max),
            "Value exceeds max_bytes",
        )
    }

    pub(crate) fn number(value: &Value) -> Option<BigRational> {
        match value {
            Value::Bool(value) => Some(BigRational::from_integer(BigInt::from(u8::from(*value)))),
            Value::Number(value) if Payload::float_number(value) => {
                BigRational::from_float(value.as_f64()?)
            }
            Value::Number(value) => Some(BigRational::from_integer(
                BigInt::from_str(value.as_str()).ok()?,
            )),
            _ => None,
        }
    }

    pub(super) fn equivalent(value: &Value, choice: &Value) -> bool {
        match (value, choice) {
            (Value::Object(left), Value::Object(right)) => {
                left.len() == right.len()
                    && left.iter().all(|(name, item)| {
                        right
                            .get(name)
                            .is_some_and(|choice| Self::equivalent(item, choice))
                    })
            }
            (Value::Array(left), Value::Array(right)) => {
                left.len() == right.len()
                    && left
                        .iter()
                        .zip(right)
                        .all(|(item, choice)| Self::equivalent(item, choice))
            }
            (Value::Number(_) | Value::Bool(_), Value::Number(_) | Value::Bool(_)) => {
                Self::number(value) == Self::number(choice)
            }
            _ => value == choice,
        }
    }
}
