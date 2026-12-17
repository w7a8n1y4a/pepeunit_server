mod csv_history;
mod validation;

pub use csv_history::{CsvRow, CsvSampleError, CsvState, HistoryRows};
pub use validation::{ConfigIssue, DataPipeOptions, DataPipeStage, TransformationField};

use std::borrow::Cow;

use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::entities::devices::payload::Rejection;

#[derive(Debug, Deserialize, Serialize)]
pub struct DataPipeConfig {
    active_period: ActivePeriod,
    pub filters: Filters,
    transformations: Option<Transformations>,
    pub processing_policy: PolicyConfig,
    pub alerts: Option<Alerts>,
}

#[derive(Debug, Deserialize, Serialize)]
struct ActivePeriod {
    #[serde(rename = "type")]
    period: Period,
    start: Option<DateTime<Utc>>,
    end: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize, Serialize)]
pub enum Period {
    Permanent,
    FromDate,
    ToDate,
    DateRange,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Hash, Serialize)]
pub enum ValueType {
    Number,
    Text,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum ListMode {
    #[serde(rename = "WhiteList")]
    Allow,
    #[serde(rename = "BlackList")]
    Deny,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub enum Threshold {
    Min,
    Max,
    Range,
}

#[derive(Debug, Default, Deserialize, Serialize)]
struct FilterRule {
    type_value_filtering: Option<ListMode>,
    filtering_values: Option<Vec<Value>>,
    type_value_threshold: Option<Threshold>,
    threshold_min: Option<i64>,
    threshold_max: Option<i64>,
}

impl FilterRule {
    fn passes_list(&self, value: &[u8], kind: ValueType) -> bool {
        let Some(mode) = self.type_value_filtering else {
            return true;
        };
        let values = self.filtering_values.as_deref().unwrap_or_default();
        let listed = match kind {
            ValueType::Number => Self::number(value)
                .is_some_and(|number| values.iter().any(|entry| entry.as_f64() == Some(number))),
            ValueType::Text => values
                .iter()
                .any(|entry| entry.as_str().is_some_and(|text| text.as_bytes() == value)),
        };
        match mode {
            ListMode::Allow => listed,
            ListMode::Deny => !listed,
        }
    }

    fn passes_threshold(&self, value: &[u8]) -> bool {
        let Some(mode) = self.type_value_threshold else {
            return true;
        };
        let Some(number) = Self::number(value) else {
            return true;
        };
        let below = self.threshold_min.is_some_and(|min| number < min as f64);
        let above = self.threshold_max.is_some_and(|max| number > max as f64);
        match mode {
            Threshold::Min => !below,
            Threshold::Max => !above,
            Threshold::Range => !(below || above),
        }
    }

    fn number(value: &[u8]) -> Option<f64> {
        let text = std::str::from_utf8(value).ok()?;
        let number = text.parse::<f64>().ok()?;
        if number.is_infinite()
            && !text.ends_with(|character: char| character.is_ascii_alphabetic())
        {
            return None;
        }
        Some(number)
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Filters {
    #[serde(flatten)]
    rules: FilterRule,
    type_input_value: ValueType,
    #[serde(default)]
    max_rate: i64,
    #[serde(default)]
    last_unique_check: bool,
    #[serde(default)]
    max_size: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_chars: Option<i64>,
}

#[derive(Debug, Deserialize, Serialize)]
struct Transformations {
    multiplication_ratio: Option<f64>,
    round_decimal_point: Option<i32>,
    slice_start: Option<i64>,
    slice_end: Option<i64>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub enum Policy {
    LastValue,
    NRecords,
    TimeWindow,
    Aggregation,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub enum Aggregation {
    Avg,
    Min,
    Max,
    Sum,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct PolicyConfig {
    policy_type: Policy,
    n_records_count: Option<i64>,
    time_window_size: Option<i64>,
    aggregation_functions: Option<Aggregation>,
}

impl Policy {
    pub const ALL: [Self; 4] = [
        Self::LastValue,
        Self::NRecords,
        Self::TimeWindow,
        Self::Aggregation,
    ];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::LastValue => "LastValue",
            Self::NRecords => "NRecords",
            Self::TimeWindow => "TimeWindow",
            Self::Aggregation => "Aggregation",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|policy| policy.as_wire() == value)
    }
}

impl Aggregation {
    pub const ALL: [Self; 4] = [Self::Avg, Self::Min, Self::Max, Self::Sum];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Avg => "Avg",
            Self::Min => "Min",
            Self::Max => "Max",
            Self::Sum => "Sum",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|function| function.as_wire() == value)
    }
}

impl ValueType {
    pub const ALL: [Self; 2] = [Self::Text, Self::Number];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Number => "Number",
            Self::Text => "Text",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        match value {
            "Number" => Some(Self::Number),
            "Text" => Some(Self::Text),
            _ => None,
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Alerts {
    #[serde(flatten)]
    rules: FilterRule,
    #[serde(default)]
    is_enabled: bool,
    #[serde(default)]
    consecutive_count: i64,
    #[serde(default)]
    max_frequency: i64,
}

#[derive(Default)]
pub struct PipeState {
    last_at: Option<DateTime<Utc>>,
    last_value: Bytes,
    alert_streak: i64,
    last_alert_at: Option<DateTime<Utc>>,
}

#[derive(Debug)]
pub enum Sample {
    LastValue {
        value: String,
        at: DateTime<Utc>,
    },
    Records {
        point: StatePoint,
        max_count: u32,
    },
    Window {
        point: StatePoint,
        expires_at: DateTime<Utc>,
    },
    Aggregate(Observation),
}

#[derive(Debug)]
pub struct StatePoint {
    pub value: Bytes,
    pub kind: ValueType,
    pub at: DateTime<Utc>,
}

#[derive(Debug)]
pub struct Observation {
    pub value: f64,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub seconds: u32,
    pub function: Aggregation,
}

#[derive(Debug)]
pub struct AggregatedPoint {
    pub value: f64,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub seconds: u32,
    pub function: Aggregation,
    pub calculated_at: DateTime<Utc>,
}

pub struct Aggregate {
    sum: f64,
    count: u64,
    min: f64,
    max: f64,
    window: Observation,
}

#[derive(Debug)]
pub struct AlertTarget {
    pub unit_io_uuid: Uuid,
    pub unit_uuid: Uuid,
    pub creator_uuid: Uuid,
    pub unit_name: String,
    pub topic_name: String,
}

#[derive(Debug)]
pub struct PipeOutput {
    pub sample: Sample,
    pub alert: Option<Alert>,
}

#[derive(Debug)]
pub struct Alert {
    pub uuid: Uuid,
    pub user_uuid: Uuid,
    pub at: DateTime<Utc>,
    pub details: AlertDetails,
}

#[derive(Debug, Serialize)]
pub struct AlertDetails {
    pub unit_io_uuid: Uuid,
    pub unit_uuid: Uuid,
    pub unit_name: String,
    pub topic_name: String,
    pub value: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    type_value_filtering: Option<ListMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    filtering_values: Option<Vec<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    type_value_threshold: Option<Threshold>,
    #[serde(skip_serializing_if = "Option::is_none")]
    threshold_min: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    threshold_max: Option<i64>,
}

impl DataPipeConfig {
    const LOG_WINDOW_SECONDS: i64 = 86_400;

    pub fn input_type(&self) -> ValueType {
        self.filters.type_input_value
    }

    pub fn policy(&self) -> Policy {
        self.processing_policy.policy_type
    }

    pub fn default_last_value() -> Self {
        Self::default_last_value_for(ValueType::Text)
    }

    pub fn default_last_value_for(kind: ValueType) -> Self {
        const DEFAULT_TEXT_LENGTH: i64 = 500;
        Self::default_last_value_with_limit(
            kind,
            (kind == ValueType::Text).then_some(DEFAULT_TEXT_LENGTH),
        )
    }

    pub fn default_last_value_with_limit(kind: ValueType, max_chars: Option<i64>) -> Self {
        const DEFAULT_FILTER_RATE: i64 = 5;
        Self {
            active_period: ActivePeriod {
                period: Period::Permanent,
                start: None,
                end: None,
            },
            filters: Filters {
                rules: FilterRule::default(),
                type_input_value: kind,
                max_rate: DEFAULT_FILTER_RATE,
                last_unique_check: false,
                max_size: 0,
                max_chars,
            },
            transformations: None,
            processing_policy: PolicyConfig {
                policy_type: Policy::LastValue,
                n_records_count: None,
                time_window_size: None,
                aggregation_functions: None,
            },
            alerts: None,
        }
    }

    pub fn default_log_window() -> Self {
        let mut config = Self::default_last_value();
        config.filters.max_rate = 0;
        config.filters.last_unique_check = false;
        config.filters.max_size = 0;
        config.filters.max_chars = None;
        config.processing_policy.policy_type = Policy::TimeWindow;
        config.processing_policy.time_window_size = Some(Self::LOG_WINDOW_SECONDS);
        config
    }

    pub fn process(
        &self,
        target: &AlertTarget,
        state: &mut PipeState,
        wire: &Bytes,
        raw: bool,
        now: DateTime<Utc>,
        enable_alerts: bool,
    ) -> Result<Option<PipeOutput>, Rejection> {
        if !self.active_period.contains(now) {
            return Ok(None);
        }

        let value = if raw {
            Bytes::from(STANDARD.encode(wire))
        } else {
            wire.clone()
        };
        if !self.filters.accepts(&value, state, now) {
            return Ok(None);
        }
        let value = self.transformations.as_ref().map_or_else(
            || value.clone(),
            |transformations| transformations.apply(&value, self.filters.type_input_value),
        );
        let sample = self
            .processing_policy
            .sample(&value, self.filters.type_input_value, now)?;
        state.last_at = Some(now);
        state.last_value = value;

        let alert = self
            .alerts
            .as_ref()
            .filter(|_| enable_alerts)
            .and_then(|alerts| alerts.evaluate(target, self.filters.type_input_value, state, now));
        Ok(Some(PipeOutput { sample, alert }))
    }
}

impl ActivePeriod {
    fn contains(&self, time: DateTime<Utc>) -> bool {
        let after = || self.start.is_some_and(|start| time > start);
        let before = || self.end.is_some_and(|end| time < end);
        match self.period {
            Period::Permanent => true,
            Period::FromDate => after(),
            Period::ToDate => before(),
            Period::DateRange => after() && before(),
        }
    }
}

impl Filters {
    fn accepts(&self, value: &[u8], state: &PipeState, now: DateTime<Utc>) -> bool {
        self.rules.passes_list(value, self.type_input_value)
            && self.rules.passes_threshold(value)
            && !state
                .last_at
                .is_some_and(|at| self.max_rate > 0 && (now - at).num_seconds() < self.max_rate)
            && (self.max_size <= 0 || value.len() <= self.max_size as usize)
            && self.max_chars.is_none_or(|limit| {
                limit <= 0
                    || std::str::from_utf8(value)
                        .is_ok_and(|text| text.chars().nth(limit as usize).is_none())
            })
            && (!self.last_unique_check || value != state.last_value)
    }
}

impl Transformations {
    fn apply(&self, value: &Bytes, kind: ValueType) -> Bytes {
        match kind {
            ValueType::Text => {
                let len = value.len() as i64;
                let index = |index: i64| {
                    let index = if index < 0 {
                        len.saturating_add(index)
                    } else {
                        index
                    };
                    index.clamp(0, len) as usize
                };
                let start = index(self.slice_start.unwrap_or_default());
                let end = index(self.slice_end.unwrap_or(len));
                value.slice(start..end.max(start))
            }
            ValueType::Number => {
                let mut result = Cow::Borrowed(value.as_ref());
                if let Some(ratio) = self.multiplication_ratio
                    && let Some(number) = FilterRule::number(&result)
                {
                    result = Cow::Owned(Self::format(number * ratio, 6).into_bytes());
                }
                if let Some(places) = self.round_decimal_point
                    && let Some(number) = FilterRule::number(&result)
                {
                    if places < 0 {
                        return Bytes::from_static(b"%!(BADPREC)");
                    }
                    result = Cow::Owned(Self::format(number, places as usize).into_bytes());
                }
                match result {
                    Cow::Borrowed(_) => value.clone(),
                    Cow::Owned(value) => Bytes::from(value),
                }
            }
        }
    }

    fn format(number: f64, places: usize) -> String {
        if number.is_nan() {
            return "NaN".into();
        }
        if number.is_infinite() {
            return if number.is_sign_negative() {
                "-Inf"
            } else {
                "+Inf"
            }
            .into();
        }
        format!("{number:.places$}")
    }
}

impl PolicyConfig {
    fn sample(
        &self,
        value: &Bytes,
        kind: ValueType,
        at: DateTime<Utc>,
    ) -> Result<Sample, Rejection> {
        match self.policy_type {
            Policy::LastValue => {
                let text = std::str::from_utf8(value)
                    .ok()
                    .filter(|text| !text.contains('\0'))
                    .ok_or_else(|| {
                        Rejection("PostgreSQL state must be UTF-8 text without NUL".into())
                    })?;
                Ok(Sample::LastValue {
                    value: text.to_owned(),
                    at,
                })
            }
            Policy::NRecords => {
                let count = self
                    .n_records_count
                    .ok_or_else(|| Rejection("NRecords count not specified in policy".into()))?;
                Ok(Sample::Records {
                    point: StatePoint {
                        value: value.clone(),
                        kind,
                        at,
                    },
                    max_count: count as u32,
                })
            }
            Policy::TimeWindow => {
                let seconds = self.time_window()?;
                Ok(Sample::Window {
                    point: StatePoint {
                        value: value.clone(),
                        kind,
                        at,
                    },
                    expires_at: at + Duration::seconds(seconds),
                })
            }
            Policy::Aggregation => {
                let function = self.aggregation_functions.ok_or_else(|| {
                    Rejection("aggregation functions not specified in policy".into())
                })?;
                let seconds = self.time_window()?;
                let size = u32::try_from(seconds)
                    .ok()
                    .filter(|size| *size != 0)
                    .ok_or_else(|| Rejection("invalid aggregation window size".into()))?;
                let value = FilterRule::number(value)
                    .ok_or_else(|| Rejection("failed to parse state as float64".into()))?;
                Ok(Sample::Aggregate(Observation::new(
                    value, at, size, function,
                )))
            }
        }
    }

    pub fn time_window(&self) -> Result<i64, Rejection> {
        self.time_window_size
            .ok_or_else(|| Rejection("time window size not specified in policy".into()))
    }
}

impl Observation {
    const UNIX_EPOCH_FROM_YEAR_ONE_SECONDS: i64 = 62_135_596_800;

    fn new(value: f64, at: DateTime<Utc>, seconds: u32, function: Aggregation) -> Self {
        let timestamp = at.timestamp();
        let offset =
            (timestamp + Self::UNIX_EPOCH_FROM_YEAR_ONE_SECONDS).rem_euclid(i64::from(seconds));
        let start = DateTime::from_timestamp(timestamp - offset, 0).unwrap_or(at);
        let end = start + Duration::seconds(i64::from(seconds));
        Self {
            value,
            start,
            end,
            seconds,
            function,
        }
    }
}

impl Aggregate {
    pub fn new(window: Observation) -> Self {
        let value = window.value;
        let mut aggregate = Self {
            window,
            sum: 0.0,
            count: 0,
            min: f64::MAX,
            max: -f64::MAX,
        };
        aggregate.add(value);
        aggregate
    }

    pub fn add(&mut self, value: f64) {
        self.sum += value;
        self.count += 1;
        self.min = self.min.min(value);
        self.max = self.max.max(value);
    }

    pub fn ended(&self, at: DateTime<Utc>) -> bool {
        self.window.end < at
    }

    pub fn finish(self, calculated_at: DateTime<Utc>) -> AggregatedPoint {
        let value = match self.window.function {
            Aggregation::Avg => self.sum / self.count as f64,
            Aggregation::Min => self.min,
            Aggregation::Max => self.max,
            Aggregation::Sum => self.sum,
        };
        AggregatedPoint {
            value,
            start: self.window.start,
            end: self.window.end,
            seconds: self.window.seconds,
            function: self.window.function,
            calculated_at,
        }
    }
}

impl Alerts {
    const MIN_FREQUENCY_SECONDS: i64 = 10;

    fn evaluate(
        &self,
        target: &AlertTarget,
        kind: ValueType,
        state: &mut PipeState,
        now: DateTime<Utc>,
    ) -> Option<Alert> {
        if !self.is_enabled {
            return None;
        }
        let show_list = self.rules.type_value_filtering.is_some();
        let show_threshold = kind == ValueType::Number && self.rules.type_value_threshold.is_some();
        if (show_list && !self.rules.passes_list(&state.last_value, kind))
            || (show_threshold && !self.rules.passes_threshold(&state.last_value))
        {
            state.alert_streak = 0;
            return None;
        }
        if state.alert_streak < self.consecutive_count {
            state.alert_streak += 1;
        }
        let frequency = self.max_frequency.max(Self::MIN_FREQUENCY_SECONDS);
        if state.alert_streak < self.consecutive_count
            || state
                .last_alert_at
                .is_some_and(|at| (now - at).num_seconds() < frequency)
        {
            return None;
        }
        state.last_alert_at = Some(now);
        let rules = &self.rules;
        Some(Alert {
            uuid: Uuid::new_v4(),
            user_uuid: target.creator_uuid,
            at: now,
            details: AlertDetails {
                unit_io_uuid: target.unit_io_uuid,
                unit_uuid: target.unit_uuid,
                unit_name: target.unit_name.clone(),
                topic_name: target.topic_name.clone(),
                value: String::from_utf8_lossy(&state.last_value).into_owned(),
                type_value_filtering: rules.type_value_filtering,
                filtering_values: if show_list {
                    Some(rules.filtering_values.clone().unwrap_or_default())
                } else {
                    None
                },
                type_value_threshold: rules.type_value_threshold.filter(|_| show_threshold),
                threshold_min: rules.threshold_min.filter(|_| show_threshold),
                threshold_max: rules.threshold_max.filter(|_| show_threshold),
            },
        })
    }
}
