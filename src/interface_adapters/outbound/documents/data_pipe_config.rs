use std::{fs, io::Write, path::PathBuf, sync::Arc};

use anyhow::{Context, Result};
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, Utc};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Number, Value};
use tempfile::{Builder, TempPath};
use yaml_rust2::{Yaml, YamlEmitter};

use super::yaml::YamlDocument;
use crate::entities::shared::error_code::ErrorCode;
use crate::entities::telemetry::data_pipe::{
    Aggregation, ConfigIssue, DataPipeConfig, DataPipeStage as Stage, ListMode, Period, Policy,
    Threshold, ValueType,
};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::telemetry::pipe_documents::{
    ConfigDocument, DataPipeDocuments, invalid_config,
};

#[derive(Clone)]
pub struct YamlDataPipe {
    yaml: Arc<YamlDocument>,
    directory: PathBuf,
    decoded: super::cache::DocumentCache<ConfigDocument>,
}

impl YamlDataPipe {
    pub fn new(directory: PathBuf) -> Result<Self> {
        Ok(Self {
            yaml: Arc::new(YamlDocument::new()?.with_timestamps()),
            directory,
            decoded: super::cache::DocumentCache::new(),
        })
    }

    pub(super) fn dump_json(config: &DataPipeConfig) -> Result<String> {
        serde_json::to_string(config).context("Encode DataPipe configuration")
    }

    fn json(text: &str) -> Result<Value, Fault> {
        serde_json::from_str(text).map_err(|_| {
            Fault::json_invalid(
                ErrorCode::DatapipeConfigJsonInvalid,
                "Data DataPipe config is invalid",
            )
        })
    }

    fn shape(mut document: Value) -> Result<ConfigDocument, ApplicationError> {
        if document.is_null() {
            return Err(
                Fault::data_pipe_invalid(ErrorCode::DatapipeIsNone, "DataPipe is None").into(),
            );
        }
        let Some(fields) = document.as_object_mut() else {
            return Ok(ConfigDocument::Invalid(vec![ConfigIssue::new(
                Stage::Alerts,
                ErrorCode::DatapipeConfigInvalid,
                "Input should be a valid dictionary or instance of DataPipeConfig",
            )]));
        };
        let mut errors = Vec::new();
        for (stage, required) in [
            (Stage::ActivePeriod, true),
            (Stage::Filters, true),
            (Stage::Transformations, false),
            (Stage::ProcessingPolicy, true),
            (Stage::Alerts, false),
        ] {
            let group = match fields.get_mut(stage.key()) {
                Some(Value::Object(group)) => group,
                None if required => {
                    errors.push(ConfigIssue::new(
                        stage,
                        ErrorCode::DatapipeConfigInvalid,
                        "Field required",
                    ));
                    continue;
                }
                Some(Value::Null) | None if !required => continue,
                _ => {
                    let description = match stage {
                        Stage::ActivePeriod => "ActivePeriod",
                        Stage::Filters => "FiltersConfig",
                        Stage::Transformations => "TransformationConfig",
                        Stage::ProcessingPolicy => "ProcessingPolicyConfig",
                        Stage::Alerts => "AlertsConfig",
                    };
                    errors.push(ConfigIssue::new(
                        stage,
                        ErrorCode::DatapipeConfigInvalid,
                        format!("Input should be a valid dictionary or instance of {description}"),
                    ));
                    continue;
                }
            };
            ConfigSection {
                stage,
                fields: group,
                errors: &mut errors,
            }
            .validate();
        }
        if !errors.is_empty() {
            return Ok(ConfigDocument::Invalid(errors));
        }
        Ok(ConfigDocument::Parsed(Box::new(
            serde_json::from_value(document).context("Read validated DataPipe configuration")?,
        )))
    }

    fn yaml(value: Value) -> Yaml {
        match value {
            Value::Null => Yaml::Null,
            Value::Bool(value) => Yaml::Boolean(value),
            Value::Number(value) => value
                .as_i64()
                .map_or_else(|| Yaml::Real(value.to_string()), Yaml::Integer),
            Value::String(value) => Yaml::String(value),
            Value::Array(values) => Yaml::Array(
                values
                    .into_iter()
                    .filter(|value| !value.is_null())
                    .map(Self::yaml)
                    .collect(),
            ),
            Value::Object(fields) => Yaml::Hash(
                fields
                    .into_iter()
                    .filter(|(_, value)| !value.is_null())
                    .map(|(name, value)| (Yaml::String(name), Self::yaml(value)))
                    .collect(),
            ),
        }
    }
}

impl DataPipeDocuments for YamlDataPipe {
    type Artifact = TempPath;

    async fn decode(&self, bytes: Vec<u8>) -> Result<Arc<ConfigDocument>, ApplicationError> {
        self.decoded
            .read(bytes, |bytes| {
                let yaml = self.yaml.clone();
                async move {
                    tokio::task::spawn_blocking(move || {
                        let value = yaml.read(&bytes).map_err(|error| {
                            Fault::data_pipe_invalid(
                                ErrorCode::DatapipeConfigInvalid,
                                format!("Value error, Invalid YAML document ({error})"),
                            )
                        })?;
                        Self::shape(value)
                    })
                    .await
                    .context("Join DataPipe YAML parser")?
                }
            })
            .await
    }

    fn load(&self, text: &str) -> Result<DataPipeConfig, ApplicationError> {
        match Self::shape(Self::json(text)?)? {
            ConfigDocument::Parsed(config) => Ok(*config),
            ConfigDocument::Invalid(issues) => Err(invalid_config(issues).into()),
        }
    }

    fn dump(&self, config: &DataPipeConfig) -> Result<String> {
        Self::dump_json(config)
    }

    async fn export(&self, text: String) -> Result<TempPath, ApplicationError> {
        let parsed = Self::json(&text)?;
        let directory = self.directory.clone();
        Ok(tokio::task::spawn_blocking(move || {
            fs::create_dir_all(&directory)?;
            let mut output = Builder::new()
                .prefix("data_pipe_")
                .suffix(".yml")
                .tempfile_in(directory)?;
            let mut yaml = String::new();
            YamlEmitter::new(&mut yaml).dump(&Self::yaml(parsed))?;
            writeln!(output, "{}", yaml.strip_prefix("---\n").unwrap_or(&yaml))?;
            Ok::<_, anyhow::Error>(output.into_temp_path())
        })
        .await
        .context("Join DataPipe YAML download")??)
    }
}

struct ConfigSection<'a> {
    stage: Stage,
    fields: &'a mut Map<String, Value>,
    errors: &'a mut Vec<ConfigIssue>,
}

impl ConfigSection<'_> {
    const MAX_RATE: i64 = 86_400;
    const MIN_ALERT_FREQUENCY: i64 = 10;
    const MAX_ALERT_STREAK: i64 = 1024;
    const MAX_DECIMAL_PLACES: i64 = 7;

    fn validate(&mut self) {
        match self.stage {
            Stage::ActivePeriod => {
                self.choice("type", &Period::ALL, true);
                self.date("start");
                self.date("end");
            }
            Stage::Filters => {
                self.rules();
                self.choice("type_input_value", &ValueType::ALL, true);
                self.integer("max_rate", true, None, Some((0, Self::MAX_RATE)));
                self.boolean("last_unique_check", false);
                self.integer("max_size", true, None, Some((0, i64::MAX)));
                self.integer("max_chars", false, None, Some((0, i64::MAX)));
            }
            Stage::Transformations => {
                self.update("multiplication_ratio", false, None, |value| {
                    let number = value
                        .as_f64()
                        .or_else(|| value.as_str().and_then(|text| text.trim().parse().ok()))
                        .or_else(|| value.as_bool().map(|value| f64::from(u8::from(value))));
                    number
                        .and_then(Number::from_f64)
                        .map(Value::Number)
                        .ok_or("Input should be a valid number")
                });
                self.integer(
                    "round_decimal_point",
                    false,
                    None,
                    Some((0, Self::MAX_DECIMAL_PLACES)),
                );
                self.integer("slice_start", false, None, None);
                self.integer("slice_end", false, None, None);
            }
            Stage::ProcessingPolicy => {
                self.choice("policy_type", &Policy::ALL, true);
                self.integer("n_records_count", false, None, None);
                self.integer("time_window_size", false, None, None);
                self.choice("aggregation_functions", &Aggregation::ALL, false);
            }
            Stage::Alerts => {
                self.rules();
                self.boolean("is_enabled", true);
                self.integer(
                    "consecutive_count",
                    true,
                    Some(1),
                    Some((1, Self::MAX_ALERT_STREAK)),
                );
                self.integer(
                    "max_frequency",
                    true,
                    Some(Self::MIN_ALERT_FREQUENCY),
                    Some((Self::MIN_ALERT_FREQUENCY, Self::MAX_RATE)),
                );
            }
        }
    }

    fn rules(&mut self) {
        self.choice("type_value_filtering", &ListMode::ALL, false);
        self.update("filtering_values", false, None, |value| {
            let Some(items) = value.as_array() else {
                return Err("Input should be a valid list");
            };
            items
                .iter()
                .map(|item| match item {
                    Value::Bool(value) => Ok(Value::from(u8::from(*value))),
                    Value::String(_) | Value::Number(_) => Ok(item.clone()),
                    _ => Err("Input should be a valid string or number"),
                })
                .collect::<Result<Vec<_>, _>>()
                .map(Value::Array)
        });
        self.choice("type_value_threshold", &Threshold::ALL, false);
        self.integer("threshold_min", false, None, None);
        self.integer("threshold_max", false, None, None);
    }

    fn issue(&mut self, message: impl Into<String>) {
        self.errors.push(ConfigIssue::new(
            self.stage,
            ErrorCode::DatapipeConfigInvalid,
            message,
        ));
    }

    fn update<E: Into<String>>(
        &mut self,
        name: &str,
        required: bool,
        default: Option<Value>,
        parse: impl FnOnce(&Value) -> Result<Value, E>,
    ) {
        match self.fields.get(name) {
            None => {
                if let Some(default) = default {
                    self.fields.insert(name.to_owned(), default);
                } else if required {
                    self.issue("Field required");
                }
            }
            Some(Value::Null) if !required => {}
            Some(value) => match parse(value) {
                Ok(value) => {
                    self.fields.insert(name.to_owned(), value);
                }
                Err(message) => self.issue(message),
            },
        }
    }

    fn choice<T: DeserializeOwned + Serialize>(
        &mut self,
        name: &str,
        allowed: &[T],
        required: bool,
    ) {
        self.update(name, required, None, |value| {
            if serde_json::from_value::<T>(value.clone()).is_ok() {
                return Ok(value.clone());
            }
            let expected = allowed
                .iter()
                .filter_map(|item| serde_json::to_value(item).ok())
                .filter_map(|item| item.as_str().map(|text| format!("'{text}'")))
                .collect::<Vec<_>>();
            let joined = expected
                .split_last()
                .map_or(String::new(), |(last, first)| {
                    if first.is_empty() {
                        last.clone()
                    } else {
                        format!("{} or {last}", first.join(", "))
                    }
                });
            Err(format!("Input should be {joined}"))
        });
    }

    fn integer(
        &mut self,
        name: &str,
        required: bool,
        default: Option<i64>,
        bounds: Option<(i64, i64)>,
    ) {
        self.update(name, required, default.map(Value::from), |value| {
            let parsed = match value {
                Value::Bool(value) => i64::from(*value),
                Value::String(value) => {
                    let text = value.trim();
                    let whole = text.split_once('.').filter(|(_, rest)| !rest.is_empty() && rest.bytes().all(|byte| byte == b'0')).map_or(text, |(whole, _)| whole);
                    whole.parse().map_err(|_| "Input should be a valid integer, unable to parse string as an integer".to_owned())?
                }
                Value::Number(value) => if let Some(number) = value.as_i64() { number } else {
                    let number = value.as_f64().filter(|number| number.fract() == 0.0 && *number >= i64::MIN as f64 && *number < -(i64::MIN as f64))
                        .ok_or_else(|| "Input should be a valid integer, got a number with a fractional part".to_owned())?;
                    number as i64
                },
                _ => return Err("Input should be a valid integer".into()),
            };
            if let Some((min, max)) = bounds {
                if parsed < min { return Err(format!("Input should be greater than or equal to {min}")); }
                if parsed > max { return Err(format!("Input should be less than or equal to {max}")); }
            }
            Ok(Value::from(parsed))
        });
    }

    fn boolean(&mut self, name: &str, default: bool) {
        self.update(name, true, Some(Value::from(default)), |value| {
            let parsed = if let Some(flag) = value.as_bool() {
                Some(flag)
            } else if let Some(number) = value.as_f64() {
                match number {
                    0.0 => Some(false),
                    1.0 => Some(true),
                    _ => None,
                }
            } else if let Some(text) = value.as_str() {
                match text.to_ascii_lowercase().as_str() {
                    "0" | "off" | "f" | "false" | "n" | "no" => Some(false),
                    "1" | "on" | "t" | "true" | "y" | "yes" => Some(true),
                    _ => None,
                }
            } else {
                return Err("Input should be a valid boolean");
            };
            parsed
                .map(Value::from)
                .ok_or("Input should be a valid boolean, unable to interpret input")
        });
    }

    fn date(&mut self, name: &str) {
        self.update(name, false, None, |value| -> Result<Value, &'static str> {
            let raw = value
                .as_str()
                .map(str::to_owned)
                .or_else(|| value.as_number().map(Number::to_string))
                .ok_or("Input should be a valid datetime")?;
            let date = parse_datetime(&raw).ok_or("Input should be a valid datetime or date")?;
            Ok(Value::from(
                date.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            ))
        });
    }
}

pub(super) fn parse_datetime(text: &str) -> Option<DateTime<Utc>> {
    if let Ok(parsed) = DateTime::parse_from_rfc3339(text) {
        return Some(parsed.to_utc());
    }
    if let Ok(local) = NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f") {
        return Some(local.and_utc());
    }
    if let Ok(local) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
        return Some(local.and_hms_opt(0, 0, 0)?.and_utc());
    }
    let parsed = speedate::DateTime::parse_str(text).ok()?;
    let local =
        DateTime::<Utc>::from_timestamp(parsed.timestamp(), parsed.time.microsecond * 1_000)?;
    let offset = FixedOffset::east_opt(parsed.time.tz_offset.unwrap_or_default())?;
    Some(DateTime::from_naive_utc_and_offset(
        local.naive_utc() - offset,
        Utc,
    ))
}
