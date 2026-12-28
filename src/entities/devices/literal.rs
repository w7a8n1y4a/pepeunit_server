use std::{cmp::Ordering, fmt, str::FromStr};

use num_bigint::BigInt;
use num_rational::BigRational;
use serde::Serialize;
use serde_json::{Number, Value};
use thiserror::Error;
use uuid::Uuid;

use super::{
    manifest::ManifestPath,
    payload::{Field, FieldKind, Payload, StringFormat},
};

#[derive(Debug, Error)]
pub enum JsonLiteralError {
    #[error("Data UnitIO state is invalid")]
    Syntax { line: usize, column: usize },
    #[error("Input state must contain finite UTF-8 JSON values")]
    InvalidValue,
}

#[derive(Debug)]
pub struct LiteralError(LiteralIssue);

#[derive(Clone, Debug, Serialize)]
pub struct LiteralIssue {
    path: Vec<ManifestPath>,
    #[serde(flatten)]
    problem: LiteralProblem,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum LiteralProblem {
    Type {
        actual: &'static str,
        expected: &'static str,
    },
    NumberRange {
        actual: Option<Number>,
        min: Option<Number>,
        max: Option<Number>,
    },
    ItemRange {
        actual: u64,
        min: Option<u64>,
        max: Option<u64>,
    },
    MaxLength {
        actual: u64,
        max: u64,
    },
    MaxBytes {
        actual: u64,
        max: u64,
    },
    Format {
        expected: &'static str,
    },
    Unknown,
    Required,
    Enum,
    Variant,
    MissingFields {
        fields: Vec<String>,
    },
    Syntax {
        line: usize,
        column: usize,
        #[serde(skip)]
        format: &'static str,
    },
    InvalidValue,
}

impl LiteralError {
    pub fn new(problem: LiteralProblem) -> Self {
        Self(LiteralIssue {
            path: Vec::new(),
            problem,
        })
    }

    pub fn at(mut self, part: impl Into<ManifestPath>) -> Self {
        self.0.path.insert(0, part.into());
        self
    }

    pub(crate) fn field(&self) -> Option<&str> {
        match self.0.path.first() {
            Some(ManifestPath::Key(field)) => Some(field),
            _ => None,
        }
    }

    pub(crate) fn problem(&self) -> &LiteralProblem {
        &self.0.problem
    }

    pub fn into_issue(self) -> LiteralIssue {
        self.0
    }
}

impl std::error::Error for LiteralError {}

impl fmt::Display for LiteralError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use LiteralProblem as Problem;

        let reason = match self.0.problem {
            Problem::Type { actual: "null", .. } => "Null requires nullable: true",
            Problem::Type { .. } => "Value does not match the declared type",
            Problem::NumberRange { .. } => "Value is outside numeric limits",
            Problem::ItemRange { .. } => "Value is outside item limits",
            Problem::MaxLength { .. } => "Value exceeds max_length",
            Problem::MaxBytes { .. } => "Value exceeds max_bytes",
            Problem::Format { .. } => "Value must be a UUID",
            Problem::Unknown => "Unexpected field",
            Problem::Required => "Required field is missing",
            Problem::Enum => "Value must belong to enum",
            Problem::Variant => "Action must select a declared variant",
            Problem::InvalidValue => "Numeric values must be finite",
            Problem::MissingFields { .. } | Problem::Syntax { .. } => return self.0.fmt(f),
        };
        write!(f, "Value error, {reason}")
    }
}

impl fmt::Display for LiteralIssue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use LiteralProblem as Problem;

        for (index, part) in self.path.iter().enumerate() {
            match part {
                ManifestPath::Key(key)
                    if key
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                        && !key.is_empty() =>
                {
                    if index != 0 {
                        f.write_str(".")?;
                    }
                    f.write_str(key)?;
                }
                ManifestPath::Key(key) => write!(f, "[{key:?}]")?,
                ManifestPath::Index(index) => write!(f, "[{index}]")?,
            }
        }
        if !self.path.is_empty() {
            f.write_str(": ")?;
        }
        match &self.problem {
            Problem::Type { actual, expected } => write!(f, "Expected {expected}, got {actual}"),
            Problem::NumberRange { actual, min, max } => {
                match actual {
                    Some(actual) => write!(f, "Value {actual} is outside the allowed range ")?,
                    None => f.write_str("Value is outside the allowed range ")?,
                }
                Self::range(f, min.as_ref(), max.as_ref())
            }
            Problem::ItemRange { actual, min, max } => {
                write!(f, "Got {actual} items, expected ")?;
                Self::range(f, min.as_ref(), max.as_ref())
            }
            Problem::MaxLength { actual, max } => {
                write!(f, "Got {actual} characters, maximum is {max}")
            }
            Problem::MaxBytes { actual, max } => write!(f, "Got {actual} bytes, maximum is {max}"),
            Problem::Format { expected } => write!(f, "Expected {expected} format"),
            Problem::Unknown => f.write_str("Unknown field"),
            Problem::Required => f.write_str("Required field is missing"),
            Problem::Enum => f.write_str("Value must be one of the declared choices"),
            Problem::Variant => f.write_str("Expected a declared variant"),
            Problem::MissingFields { fields } => write!(
                f,
                "Required Unit settings are missing: {}",
                fields.join(", ")
            ),
            Problem::Syntax {
                line,
                column,
                format,
            } => {
                write!(f, "Invalid {format} at line {line}, column {column}")
            }
            Problem::InvalidValue => f.write_str("Expected finite UTF-8 JSON values"),
        }
    }
}

impl LiteralIssue {
    fn range<T: fmt::Display>(
        f: &mut fmt::Formatter<'_>,
        min: Option<&T>,
        max: Option<&T>,
    ) -> fmt::Result {
        match (min, max) {
            (Some(min), Some(max)) => write!(f, "{min}–{max}"),
            (Some(min), None) => write!(f, "at least {min}"),
            (None, Some(max)) => write!(f, "at most {max}"),
            (None, None) => f.write_str("any value"),
        }
    }
}

pub struct ManifestLiteral;

impl ManifestLiteral {
    pub fn parse_json(text: &str) -> Result<Value, JsonLiteralError> {
        let mut document = serde_json::from_str(text).map_err(|error| {
            if error.to_string().starts_with("recursion limit exceeded") {
                JsonLiteralError::InvalidValue
            } else {
                JsonLiteralError::Syntax {
                    line: error.line().max(1),
                    column: error.column().max(1),
                }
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
            Payload::Raw(_) => Err(LiteralError::new(LiteralProblem::Type {
                actual: FieldKind::Bytes.name(),
                expected: field.kind.name(),
            })),
        }
    }

    pub fn json(field: &Field, value: &Value) -> Result<(), LiteralError> {
        Self::json_value(field, value, false)
    }

    fn json_value(field: &Field, value: &Value, secret: bool) -> Result<(), LiteralError> {
        use LiteralProblem as Problem;

        let secret = secret || field.secret;
        let actual = Self::kind(value);
        let accepted = match (field.kind, actual) {
            (FieldKind::Any, _) | (FieldKind::Float, Some(FieldKind::Int)) => true,
            (_, None) => field.nullable,
            (expected, actual) => Some(expected) == actual,
        };
        if !accepted {
            return Err(LiteralError::new(Problem::Type {
                actual: actual.map_or("null", FieldKind::name),
                expected: field.kind.name(),
            }));
        }
        if let Some(choices) = &field.choices
            && !value.is_null()
            && !choices.iter().any(|choice| Self::equivalent(value, choice))
        {
            return Err(LiteralError::new(Problem::Enum));
        }
        match value {
            Value::Object(object) if field.kind == FieldKind::Object => {
                let variants = field.variants.is_some();
                let declared =
                    field.object_fields(object.get(Field::ACTION).and_then(Value::as_str));
                if variants && declared.is_none() {
                    return Err(LiteralError::new(Problem::Variant).at(Field::ACTION));
                }
                for (name, child) in declared.into_iter().flatten() {
                    if let Some(value) = object.get(name) {
                        Self::json_value(child, value, secret)
                            .map_err(|error| error.at(name.as_str()))?;
                    } else if !child.optional {
                        return Err(LiteralError::new(Problem::Required).at(name.as_str()));
                    }
                }
                if !field.extra
                    && let Some(name) = object.keys().find(|&name| {
                        !(variants && name == Field::ACTION)
                            && !declared.is_some_and(|fields| fields.contains_key(name))
                    })
                {
                    return Err(LiteralError::new(Problem::Unknown).at(name.as_str()));
                }
            }
            Value::Array(items) => {
                if let Some(item) = field.items.as_deref() {
                    for (index, value) in items.iter().enumerate() {
                        Self::json_value(item, value, secret)
                            .map_err(|error| error.at(ManifestPath::Index(index)))?;
                    }
                }
                let actual = items.len() as u64;
                if field.min_items.is_some_and(|min| actual < min)
                    || field.max_items.is_some_and(|max| actual > max)
                {
                    return Err(LiteralError::new(Problem::ItemRange {
                        actual,
                        min: field.min_items,
                        max: field.max_items,
                    }));
                }
            }
            Value::Number(raw) if field.min.is_some() || field.max.is_some() => {
                let number =
                    Self::number(value).ok_or_else(|| LiteralError::new(Problem::InvalidValue))?;
                for (bound, fails) in [
                    (&field.min, Ordering::Less),
                    (&field.max, Ordering::Greater),
                ] {
                    if let Some(bound) = bound
                        .as_ref()
                        .and_then(|bound| Self::number(&Value::Number(bound.clone())))
                        && number.cmp(&bound) == fails
                    {
                        return Err(LiteralError::new(Problem::NumberRange {
                            actual: (!secret).then(|| raw.clone()),
                            min: field.min.clone(),
                            max: field.max.clone(),
                        }));
                    }
                }
            }
            Value::String(text) => {
                if let Some(max) = field.max_length {
                    let actual = text.chars().count() as u64;
                    if actual > max {
                        return Err(LiteralError::new(Problem::MaxLength { actual, max }));
                    }
                }
                if field.kind != FieldKind::Any {
                    Self::byte_limit(field, text.len())?;
                }
                if matches!(field.format, Some(StringFormat::Uuid)) {
                    let text = text.to_ascii_lowercase();
                    if Uuid::try_parse(&text).is_err() {
                        return Err(LiteralError::new(Problem::Format { expected: "uuid" }));
                    }
                }
            }
            _ => {}
        }
        if field.kind == FieldKind::Any && field.max_bytes.is_some() {
            Self::byte_limit(field, value.to_string().len())?;
        }
        Ok(())
    }

    pub(crate) fn kind(value: &Value) -> Option<FieldKind> {
        Some(match value {
            Value::Null => return None,
            Value::Bool(_) => FieldKind::Bool,
            Value::Number(number) if Payload::float_number(number) => FieldKind::Float,
            Value::Number(_) => FieldKind::Int,
            Value::String(_) => FieldKind::String,
            Value::Array(_) => FieldKind::Array,
            Value::Object(_) => FieldKind::Object,
        })
    }

    fn byte_limit(field: &Field, size: usize) -> Result<(), LiteralError> {
        let actual = size as u64;
        if let Some(max) = field.max_bytes
            && actual > max
        {
            return Err(LiteralError::new(LiteralProblem::MaxBytes { actual, max }));
        }
        Ok(())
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
