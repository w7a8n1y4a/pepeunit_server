use std::borrow::Cow;

use axum::http::{HeaderMap, header};
use chrono::{DateTime, FixedOffset, NaiveDateTime, SecondsFormat, Timelike, Utc};
use num_bigint::BigInt;
use serde::Serialize;
use serde_json::{Map, Value, json};
use speedate::{DateTimeConfig, MicrosecondsPrecisionOverflowBehavior, TimeConfig};
use strum::EnumMessage;
use url::form_urlencoded;
use uuid::Uuid;

use super::ApiError;
use crate::entities::devices::topics::Visibility;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::pagination::{PageRequest, SortOrder};

pub(super) struct Query<'a> {
    parameters: Vec<(Cow<'a, str>, Cow<'a, str>)>,
}

impl<'a> Query<'a> {
    const OFFSET: &str = "offset";
    const LIMIT: &str = "limit";
    const INT_MESSAGE: &str =
        "Input should be a valid integer, unable to parse string as an integer";

    pub fn new(query: Option<&'a str>) -> Self {
        Self {
            parameters: form_urlencoded::parse(query.unwrap_or_default().as_bytes()).collect(),
        }
    }

    pub fn all<'q>(&'q self, name: &'q str) -> impl Iterator<Item = &'q str> + 'q {
        self.parameters
            .iter()
            .filter_map(move |(key, value)| (key == name).then_some(value.as_ref()))
    }

    pub fn one(&self, name: &str) -> Option<&str> {
        self.parameters
            .iter()
            .rev()
            .find_map(|(key, value)| (key == name).then_some(value.as_ref()))
    }

    pub fn values_or<const N: usize>(&self, name: &str, defaults: [&str; N]) -> Vec<String> {
        let values: Vec<_> = self.all(name).map(str::to_owned).collect();
        if values.is_empty() {
            defaults.into_iter().map(str::to_owned).collect()
        } else {
            values
        }
    }

    pub fn page(&self, errors: &mut Vec<ValidationIssue>) -> PageRequest {
        PageRequest {
            offset: self.integer(Self::OFFSET, errors),
            limit: self.integer(Self::LIMIT, errors),
        }
    }

    pub fn bounded_page(&self, maximum: i32, errors: &mut Vec<ValidationIssue>) -> PageRequest {
        let offset = self.bounded_integer(Self::OFFSET, None, errors);
        let limit = self.bounded_integer(Self::LIMIT, Some(maximum), errors);
        PageRequest { offset, limit }
    }

    pub fn order(
        &self,
        name: &'static str,
        errors: &mut Vec<ValidationIssue>,
    ) -> Option<SortOrder> {
        match self.one(name)? {
            "asc" => Some(SortOrder::Ascending),
            "desc" => Some(SortOrder::Descending),
            input => {
                errors.push(ValidationIssue::enum_value(
                    ["query", name],
                    input,
                    "'asc' or 'desc'".to_owned(),
                ));
                None
            }
        }
    }

    pub fn boolean(&self, name: &'static str, errors: &mut Vec<ValidationIssue>) -> Option<bool> {
        let input = self.one(name)?;
        read_bool(input).or_else(|| {
            errors.push(ValidationIssue::boolean_parsing(
                ["query", name],
                Value::from(input),
            ));
            None
        })
    }

    pub fn uuids(&self, name: &'static str, errors: &mut Vec<ValidationIssue>) -> Vec<Uuid> {
        self.all(name)
            .enumerate()
            .filter_map(|(index, value)| {
                ValidationIssue::query_uuid(name, index, value)
                    .map_err(|issue| errors.push(issue))
                    .ok()
            })
            .collect()
    }

    pub fn uuid(&self, name: &'static str, errors: &mut Vec<ValidationIssue>) -> Option<Uuid> {
        ValidationIssue::uuid("query", name, self.one(name)?)
            .map_err(|issue| errors.push(issue))
            .ok()
    }

    pub fn required_uuid(&self, name: &'static str) -> Result<Uuid, ValidationIssue> {
        let input = self
            .one(name)
            .ok_or_else(|| ValidationIssue::missing(["query", name], Value::Null))?;
        ValidationIssue::uuid("query", name, input)
    }

    pub fn datetime(&self, name: &'static str) -> Result<DateTime<Utc>, ValidationIssue> {
        let input = self
            .one(name)
            .ok_or_else(|| ValidationIssue::missing(["query", name], Value::Null))?;
        let (local, offset) = Self::parse_datetime(name, input)?;
        let offset = offset.ok_or_else(|| {
            ValidationIssue::new(
                "timezone_aware",
                ["query", name],
                "Input should have timezone info",
                Value::from(input),
            )
        })?;
        Ok(DateTime::from_naive_utc_and_offset(local - offset, Utc))
    }

    pub fn optional_datetime(
        &self,
        name: &'static str,
        errors: &mut Vec<ValidationIssue>,
    ) -> Option<(NaiveDateTime, Option<FixedOffset>)> {
        Self::parse_datetime(name, self.one(name)?)
            .map_err(|issue| errors.push(issue))
            .ok()
    }

    fn parse_datetime(
        name: &'static str,
        input: &str,
    ) -> Result<(NaiveDateTime, Option<FixedOffset>), ValidationIssue> {
        let config = DateTimeConfig {
            time_config: TimeConfig {
                unix_timestamp_offset: Some(0),
                microseconds_precision_overflow_behavior:
                    MicrosecondsPrecisionOverflowBehavior::Truncate,
            },
            ..Default::default()
        };
        let (timestamp, nanoseconds, offset) =
            match speedate::DateTime::parse_str_with_config(input, &config) {
                Ok(value) => (
                    value.timestamp(),
                    value.time.microsecond * 1_000,
                    value.time.tz_offset.and_then(FixedOffset::east_opt),
                ),
                Err(_) => match speedate::Date::parse_str_rfc3339(input) {
                    Ok(date) => (date.timestamp(), 0, None),
                    Err(error) => {
                        return Err(ValidationIssue::datetime_parsing(
                            name,
                            input,
                            error.get_documentation().unwrap_or("invalid datetime"),
                        ));
                    }
                },
            };
        let local = DateTime::from_timestamp(timestamp, nanoseconds)
            .ok_or_else(|| {
                ValidationIssue::datetime_parsing(
                    name,
                    input,
                    "datetime is outside the supported range",
                )
            })?
            .naive_utc();
        Ok((local, offset))
    }

    pub fn integer(&self, name: &'static str, errors: &mut Vec<ValidationIssue>) -> Option<BigInt> {
        let input = self.one(name)?;
        match parse_integer(input) {
            Some(value) => Some(value),
            None => {
                errors.push(ValidationIssue::new(
                    "int_parsing",
                    ["query", name],
                    Self::INT_MESSAGE,
                    Value::from(input),
                ));
                None
            }
        }
    }

    fn bounded_integer(
        &self,
        name: &'static str,
        maximum: Option<i32>,
        errors: &mut Vec<ValidationIssue>,
    ) -> Option<BigInt> {
        let value = self.integer(name, errors)?;
        let bound = if value.sign() == num_bigint::Sign::Minus {
            Some(("greater_than_equal", "greater than or equal to", "ge", 0))
        } else {
            maximum
                .filter(|maximum| value > BigInt::from(*maximum))
                .map(|maximum| ("less_than_equal", "less than or equal to", "le", maximum))
        };
        if let Some((kind, comparison, operation, bound)) = bound {
            let mut issue = ValidationIssue::new(
                kind,
                ["query", name],
                format!("Input should be {comparison} {bound}"),
                Value::from(self.one(name)),
            );
            issue.ctx = Some(Box::new(json!({(operation): bound})));
            errors.push(issue);
        }
        Some(value)
    }
}

fn parse_integer(input: &str) -> Option<BigInt> {
    let text = input.trim();
    let integer = match text.split_once('.') {
        Some((int, fraction))
            if !fraction.is_empty() && fraction.bytes().all(|byte| byte == b'0') =>
        {
            int
        }
        _ => text,
    };
    integer.parse().ok()
}

#[derive(Serialize)]
pub(super) struct ValidationIssue {
    #[serde(rename = "type")]
    kind: Cow<'static, str>,
    loc: Vec<Value>,
    msg: String,
    input: Box<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ctx: Option<Box<Value>>,
    #[serde(skip)]
    error_code: Option<ErrorCode>,
}

#[derive(Serialize)]
pub(super) struct ValidationResponse {
    pub detail: Vec<ValidationIssue>,
}

pub(super) fn utc_timestamp(time: NaiveDateTime) -> String {
    let precision = if time.nanosecond() == 0 {
        SecondsFormat::Secs
    } else {
        SecondsFormat::Micros
    };
    time.and_utc().to_rfc3339_opts(precision, true)
}

impl ValidationIssue {
    pub fn new<const N: usize>(
        kind: impl Into<Cow<'static, str>>,
        location: [&'static str; N],
        message: impl Into<String>,
        input: Value,
    ) -> Self {
        Self {
            kind: kind.into(),
            loc: location.into_iter().map(Value::from).collect(),
            msg: message.into(),
            input: Box::new(input),
            ctx: None,
            error_code: None,
        }
    }

    pub fn missing<const N: usize>(location: [&'static str; N], input: Value) -> Self {
        Self::new("missing", location, "Field required", input)
    }

    pub fn coded(name: &'static str, code: ErrorCode, message: &'static str, input: Value) -> Self {
        let mut issue = Self::new(
            format!("error.{}", code.number()),
            ["body", name],
            message,
            input,
        );
        issue.error_code = Some(code);
        issue
    }

    pub(super) fn log_failure(&self) -> Option<super::access_log::Failure> {
        self.error_code.map(|code| super::access_log::Failure {
            code: code.number(),
            message: self.msg.clone().into(),
        })
    }

    pub(super) fn redact_credentials(&mut self) {
        if self.loc.first().and_then(Value::as_str) != Some("body") {
            return;
        }
        if self.loc.iter().filter_map(Value::as_str).any(is_credential) {
            *self.input = Value::Null;
        } else {
            redact_credentials(&mut self.input);
        }
    }

    fn boolean_parsing(location: [&'static str; 2], input: Value) -> Self {
        Self::new(
            "bool_parsing",
            location,
            "Input should be a valid boolean, unable to interpret input",
            input,
        )
    }

    pub fn optional_boolean(
        fields: &Map<String, Value>,
        name: &'static str,
    ) -> Result<Option<bool>, Self> {
        let Some(value) = fields.get(name).filter(|value| !value.is_null()) else {
            return Ok(None);
        };
        let location = ["body", name];
        match value {
            Value::Bool(value) => Ok(Some(*value)),
            Value::Number(number) => match number.as_f64() {
                Some(0.0) => Ok(Some(false)),
                Some(1.0) => Ok(Some(true)),
                _ => Err(Self::boolean_parsing(location, value.clone())),
            },
            Value::String(text) => read_bool(text)
                .map(Some)
                .ok_or_else(|| Self::boolean_parsing(location, value.clone())),
            _ => Err(Self::new(
                "bool_type",
                location,
                "Input should be a valid boolean",
                value.clone(),
            )),
        }
    }

    pub fn optional_text(
        fields: &Map<String, Value>,
        name: &'static str,
    ) -> Result<Option<String>, Self> {
        match fields.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(text)) => Ok(Some(text.clone())),
            Some(other) => Err(Self::string_type(name, other.clone())),
        }
    }

    pub fn text(fields: &Map<String, Value>, name: &'static str) -> Result<String, Self> {
        let input = Self::required_field(fields, name)?;
        input
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| Self::string_type(name, input.clone()))
    }

    pub fn integer(value: &Value, name: &'static str) -> Result<BigInt, Self> {
        let location = ["body", name];
        match value {
            Value::Bool(flag) => Ok(BigInt::from(u8::from(*flag))),
            Value::String(text) => parse_integer(text).ok_or_else(|| {
                Self::new("int_parsing", location, Query::INT_MESSAGE, value.clone())
            }),
            Value::Number(number) => parse_integer(number.as_str())
                .or_else(|| {
                    number
                        .as_f64()
                        .filter(|number| number.fract() == 0.0)
                        .and_then(|number| {
                            use num_traits::FromPrimitive;
                            BigInt::from_f64(number)
                        })
                })
                .ok_or_else(|| {
                    Self::new(
                        "int_from_float",
                        location,
                        "Input should be a valid integer, got a number with a fractional part",
                        value.clone(),
                    )
                }),
            _ => Err(Self::new(
                "int_type",
                location,
                "Input should be a valid integer",
                value.clone(),
            )),
        }
    }

    pub fn decimal(value: &Value, name: &'static str) -> Result<serde_json::Number, Self> {
        let location = ["body", name];
        let parsed = match value {
            Value::Number(number) => number.as_f64(),
            Value::Bool(value) => Some(f64::from(u8::from(*value))),
            Value::String(text) => text.trim().parse().ok(),
            _ => {
                return Err(Self::new(
                    "float_type",
                    location,
                    "Input should be a valid number",
                    value.clone(),
                ));
            }
        };
        parsed
            .and_then(serde_json::Number::from_f64)
            .ok_or_else(|| {
                Self::new(
                    "float_parsing",
                    location,
                    "Input should be a valid number, unable to parse string as a number",
                    value.clone(),
                )
            })
    }

    pub fn visibility(value: &Value, name: &'static str) -> Result<Visibility, Self> {
        value
            .as_str()
            .and_then(Visibility::from_wire)
            .ok_or_else(|| {
                let [public, internal, private] = Visibility::ALL.map(Visibility::as_wire);
                Self::enum_value(
                    ["body", name],
                    value.clone(),
                    format!("'{public}', '{internal}' or '{private}'"),
                )
            })
    }

    pub fn strings<const N: usize>(
        body: Option<Value>,
        names: [&'static str; N],
        mut detail: Vec<Self>,
    ) -> Result<[String; N], ApiError> {
        let fields = match Self::object(body) {
            Ok(fields) => fields,
            Err(issue) => {
                detail.push(issue);
                return Err(ApiError::Request(ValidationResponse { detail }));
            }
        };
        let values = names.map(|name| {
            let issue = match fields.get(name) {
                Some(Value::String(value)) => return value.clone(),
                Some(other) => Self::string_type(name, other.clone()),
                None => Self::missing(["body", name], Value::Object(fields.clone())),
            };
            detail.push(issue);
            String::new()
        });
        if detail.is_empty() {
            Ok(values)
        } else {
            Err(ApiError::Request(ValidationResponse { detail }))
        }
    }

    pub fn optional_string(
        body: Option<Value>,
        name: &'static str,
    ) -> Result<Option<String>, ApiError> {
        let mut fields = Self::object(body).map_err(Self::into_request)?;
        match fields.remove(name) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(text)) => Ok(Some(text)),
            Some(other) => Err(Self::string_type(name, other).into_request()),
        }
    }

    pub fn object(body: Option<Value>) -> Result<Map<String, Value>, Self> {
        match body {
            Some(Value::Object(fields)) => Ok(fields),
            None => Err(Self::missing(["body"], Value::Null)),
            Some(value) => Err(Self::new(
                "model_attributes_type",
                ["body"],
                "Input should be a valid dictionary or object to extract fields from",
                value,
            )),
        }
    }

    pub fn required_field<'a>(
        fields: &'a Map<String, Value>,
        name: &'static str,
    ) -> Result<&'a Value, Self> {
        fields
            .get(name)
            .ok_or_else(|| Self::missing(["body", name], Value::Object(fields.clone())))
    }

    pub fn body_uuid(fields: &Map<String, Value>, name: &'static str) -> Result<Uuid, Self> {
        let input = Self::required_field(fields, name)?;
        let Some(value) = input.as_str() else {
            return Err(Self::new(
                "uuid_type",
                ["body", name],
                "UUID input should be a string, bytes or UUID object",
                input.clone(),
            ));
        };
        Self::uuid("body", name, value)
    }

    pub fn optional_body_uuid(
        fields: &Map<String, Value>,
        name: &'static str,
    ) -> Result<Option<Uuid>, Self> {
        match fields.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(_) => Self::body_uuid(fields, name).map(Some),
        }
    }

    fn string_type(name: &'static str, value: Value) -> Self {
        Self::new(
            "string_type",
            ["body", name],
            "Input should be a valid string",
            value,
        )
    }

    fn datetime_parsing(name: &'static str, input: &str, error: &str) -> Self {
        let mut issue = Self::new(
            "datetime_from_date_parsing",
            ["query", name],
            format!("Input should be a valid datetime or date, {error}"),
            Value::from(input),
        );
        issue.ctx = Some(Box::new(json!({"error": error})));
        issue
    }

    pub fn into_request(self) -> ApiError {
        ApiError::Request(ValidationResponse { detail: vec![self] })
    }

    pub fn enum_value(
        location: [&'static str; 2],
        input: impl Into<Value>,
        expected: String,
    ) -> Self {
        let mut issue = Self::new(
            "enum",
            location,
            format!("Input should be {expected}"),
            input.into(),
        );
        issue.ctx = Some(Box::new(json!({"expected": expected})));
        issue
    }

    pub fn pattern(location: [&'static str; 2], input: &str, pattern: String) -> Self {
        let mut issue = Self::new(
            "string_pattern_mismatch",
            location,
            format!("String should match pattern '{pattern}'"),
            Value::from(input),
        );
        issue.ctx = Some(Box::new(json!({"pattern": pattern})));
        issue
    }

    pub fn path_uuid(name: &'static str, input: &str) -> Result<Uuid, ApiError> {
        Self::uuid("path", name, input).map_err(Self::into_request)
    }

    pub fn query_uuid(name: &'static str, index: usize, input: &str) -> Result<Uuid, Self> {
        Self::uuid("query", name, input).map_err(|mut issue| {
            issue.loc.push(Value::from(index));
            issue
        })
    }

    pub fn uuid(location: &'static str, name: &'static str, input: &str) -> Result<Uuid, Self> {
        Uuid::try_parse(input).map_err(|_| {
            let error = input.chars().enumerate().find_map(|(index, character)| {
                (!character.is_ascii_hexdigit() && character != '-').then(|| {
                    format!("invalid character: expected an optional prefix of `urn:uuid:` followed by [0-9a-fA-F-], found `{character}` at {}", index + 1)
                })
            }).unwrap_or_else(|| format!("invalid length: expected length 32 for simple format, found {}", input.len()));
            let mut issue = Self::new(
                "uuid_parsing",
                [location, name],
                format!("Input should be a valid UUID, {error}"),
                Value::from(input),
            );
            issue.ctx = Some(Box::new(json!({"error": error})));
            issue
        })
    }

    pub fn body(headers: &HeaderMap, bytes: &[u8]) -> Result<Option<Value>, ApiError> {
        if bytes.is_empty() {
            return Ok(None);
        }
        let text = std::str::from_utf8(bytes).map_err(|_| ApiError::MalformedBody)?;
        let media = headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .map(str::trim)
            .map(str::to_ascii_lowercase);
        let json_media = media
            .as_deref()
            .and_then(|value| value.strip_prefix("application/"))
            .is_some_and(|value| value == "json" || value.ends_with("+json"));
        if !json_media {
            return Ok(Some(Value::from(text)));
        }
        serde_json::from_str(text)
            .map(Some)
            .map_err(|error| Self::invalid_json(text, error))
    }

    fn invalid_json(text: &str, error: serde_json::Error) -> ApiError {
        let line_start = text
            .split_inclusive('\n')
            .take(error.line().saturating_sub(1))
            .map(str::len)
            .sum::<usize>();
        let index = line_start + error.column().saturating_sub(usize::from(!error.is_eof()));
        let rendered = error.to_string();
        let message = rendered.split(" at line ").next().unwrap_or(&rendered);
        let tree = match message {
            "key must be a string" | "EOF while parsing an object" => {
                "Expecting property name enclosed in double quotes"
            }
            "expected `:`" => "Expecting ':' delimiter",
            "expected `,` or `}`" | "expected `,` or `]`" => "Expecting ',' delimiter",
            "trailing characters" => "Extra data",
            "trailing comma" if text.as_bytes().get(index) == Some(&b'}') => {
                "Illegal trailing comma before end of object"
            }
            "trailing comma" => "Illegal trailing comma before end of array",
            "invalid escape" => "Invalid \\escape",
            _ => "Expecting value",
        };
        let mut position = text
            .bytes()
            .take(index)
            .filter(|byte| byte & 0xc0 != 0x80)
            .count();
        if message == "trailing comma" {
            position = position.saturating_sub(1);
        }
        let issue = Self {
            kind: "json_invalid".into(),
            loc: vec![Value::from("body"), Value::from(position)],
            msg: "JSON decode error".into(),
            input: Box::new(json!({})),
            ctx: Some(Box::new(json!({"error": tree}))),
            error_code: None,
        };
        ApiError::Request(ValidationResponse {
            detail: vec![issue],
        })
    }
}

fn read_bool(input: &str) -> Option<bool> {
    match input.to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" | "t" | "y" => Some(true),
        "0" | "false" | "off" | "no" | "f" | "n" => Some(false),
        _ => None,
    }
}

fn is_credential(name: &str) -> bool {
    matches!(
        name,
        "credentials"
            | "pat_token"
            | "token"
            | "challenge"
            | "signature"
            | "env_json_string"
            | "pu_instance_github_token_pat"
            | "pu_telegram_proxy_url"
            | "pu_telegram_token"
    )
}

fn redact_credentials(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            for (name, field) in fields {
                if is_credential(name) {
                    *field = Value::Null;
                } else {
                    redact_credentials(field);
                }
            }
        }
        Value::Array(fields) => fields.iter_mut().for_each(redact_credentials),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_credentials_from_validation_input() {
        let mut missing = ValidationIssue::missing(
            ["body", "platform"],
            json!({"credentials": {"pat_token": "sample"}, "is_public_repository": false}),
        );
        let mut invalid = ValidationIssue::string_type("pat_token", json!(["sample"]));
        missing.redact_credentials();
        invalid.redact_credentials();
        assert_eq!(
            *missing.input,
            json!({"credentials": null, "is_public_repository": false})
        );
        assert_eq!(*invalid.input, Value::Null);
    }
}
