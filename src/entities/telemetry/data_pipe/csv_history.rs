use chrono::{DateTime, TimeDelta, Timelike, Utc};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

use super::{DataPipeConfig, FilterRule, ListMode, Period, Policy, Threshold};
use crate::entities::devices::payload::Payload;
use crate::entities::shared::error_code::ErrorCode;
use crate::entities::telemetry::samples::{StoredSample, StoredState};

#[derive(PartialEq)]
pub enum CsvState {
    Number(f64),
    Text(String),
}

pub struct CsvRow {
    pub created: DateTime<Utc>,
    pub state: CsvState,
    pub window: Option<(DateTime<Utc>, DateTime<Utc>)>,
}

pub struct HistoryRows<'a> {
    config: &'a DataPipeConfig,
    unit_io: Uuid,
    minimum_window: u32,
    previous: Option<CsvRow>,
}

#[derive(Debug, Error)]
#[error("{message}")]
pub struct CsvSampleError {
    pub code: ErrorCode,
    pub message: String,
}

impl CsvSampleError {
    pub fn row(index: usize, code: ErrorCode, message: impl std::fmt::Display) -> Self {
        Self {
            code,
            message: format!("Row {index}: {message}"),
        }
    }
}

impl CsvState {
    pub fn number_text(number: f64) -> String {
        if number.is_nan() {
            "nan".into()
        } else if number.is_infinite() {
            number.to_string()
        } else {
            Payload::format_float(number)
        }
    }

    fn text(&self) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Number(number) => Self::number_text(*number),
        }
    }

    fn listed(&self, values: &[Value]) -> bool {
        values.iter().any(|value| match self {
            Self::Text(text) => match value {
                Value::String(value) => value == text,
                Value::Number(value) => value.as_str() == text,
                Value::Bool(value) => (if *value { "true" } else { "false" }) == text,
                Value::Null => text == "null",
                Value::Array(_) | Value::Object(_) => {
                    serde_json::to_string(value).is_ok_and(|value| value == *text)
                }
            },
            Self::Number(number) => {
                value
                    .as_f64()
                    .or_else(|| value.as_str()?.parse::<f64>().ok())
                    == Some(*number)
            }
        })
    }
}

impl<'a> HistoryRows<'a> {
    pub fn new(config: &'a DataPipeConfig, unit_io: Uuid, minimum_window: u32) -> Self {
        Self {
            config,
            unit_io,
            minimum_window,
            previous: None,
        }
    }

    pub fn check_order(&self, index: usize, at: DateTime<Utc>) -> Result<(), CsvSampleError> {
        if self
            .previous
            .as_ref()
            .is_some_and(|previous| previous.created > at)
        {
            return Err(CsvSampleError::row(
                index,
                ErrorCode::DatapipeCsvNotMonotonic,
                "create_datetime < previous_create_datetime",
            ));
        }
        Ok(())
    }

    pub fn append(
        &mut self,
        index: usize,
        row: CsvRow,
        now: DateTime<Utc>,
    ) -> Result<StoredSample, CsvSampleError> {
        self.check_order(index, row.created)?;
        self.check_period(index, row.created)?;
        self.config.filters.rules.check_csv(index, &row.state)?;
        self.check_spacing(index, &row)?;
        let state = row.state.text();
        let size = state.chars().count();
        let size = u32::try_from(size).map_err(|_| {
            CsvSampleError::row(
                index,
                ErrorCode::DatapipeCsvMaxSize,
                "length state > max_size",
            )
        })?;
        if self.config.filters.max_size > 0 && i64::from(size) > self.config.filters.max_size {
            return Err(CsvSampleError::row(
                index,
                ErrorCode::DatapipeCsvMaxSize,
                "length state > max_size",
            ));
        }
        let policy = &self.config.processing_policy;
        let record = || StoredState {
            unit_io_uuid: self.unit_io,
            state,
            kind: self.config.input_type(),
            created: row.created.naive_utc(),
            size,
        };
        let sample = match policy.policy_type {
            Policy::NRecords => {
                let max_count = policy
                    .n_records_count
                    .and_then(|value| u32::try_from(value).ok())
                    .ok_or_else(|| {
                        CsvSampleError::row(
                            index,
                            ErrorCode::DatapipeNRecordsRequired,
                            "n_records_count is required for N_RECORDS",
                        )
                    })?;
                if index > max_count as usize {
                    return Err(CsvSampleError {
                        code: ErrorCode::DatapipeCsvNRecordsLimit,
                        message: "For NRecords: number of records exceeds limit n_records_count"
                            .into(),
                    });
                }
                StoredSample::NRecords {
                    record: record(),
                    max_count,
                }
            }
            Policy::TimeWindow => {
                let interval = self.window_size(index)?;
                let expiration = row.created + TimeDelta::seconds(interval.into());
                if row.created > now || expiration < now {
                    return Err(CsvSampleError::row(
                        index,
                        ErrorCode::DatapipeCsvWindowDatetime,
                        "For TimeWindow: create_datetime is outside the range of valid values from time_window_size",
                    ));
                }
                StoredSample::TimeWindow {
                    record: record(),
                    expiration: expiration.naive_utc(),
                }
            }
            Policy::Aggregation => self.aggregate(index, &row)?,
            Policy::LastValue => {
                return Err(CsvSampleError::row(
                    index,
                    ErrorCode::DatapipeLastValueUnsupported,
                    "LastValue type is not supported on this function",
                ));
            }
        };
        self.previous = Some(row);
        Ok(sample)
    }

    fn check_period(&self, index: usize, created: DateTime<Utc>) -> Result<(), CsvSampleError> {
        let period = &self.config.active_period;
        let before = period.start.is_some_and(|start| created < start);
        let after = period.end.is_some_and(|end| created > end);
        let (code, message) = match period.period {
            Period::FromDate if before => (
                ErrorCode::DatapipeCsvBeforeActiveStart,
                "create_datetime is outside the start of the active period",
            ),
            Period::ToDate if after => (
                ErrorCode::DatapipeCsvAfterActiveEnd,
                "create_datetime is outside the end of the active period",
            ),
            Period::DateRange if before || after => (
                ErrorCode::DatapipeCsvOutsideActiveRange,
                "create_datetime is outside the start or end of the active period",
            ),
            _ => return Ok(()),
        };
        Err(CsvSampleError::row(index, code, message))
    }

    fn check_spacing(&self, index: usize, row: &CsvRow) -> Result<(), CsvSampleError> {
        if !matches!(
            self.config.processing_policy.policy_type,
            Policy::NRecords | Policy::TimeWindow
        ) {
            return Ok(());
        }
        let Some(previous) = &self.previous else {
            return Ok(());
        };
        let filter = &self.config.filters;
        if filter.max_rate > 0
            && row.created - previous.created < TimeDelta::seconds(filter.max_rate)
        {
            return Err(CsvSampleError::row(
                index,
                ErrorCode::DatapipeCsvMaxRate,
                "the time difference between the previous entry and the current one, less than max_rate",
            ));
        }
        if filter.last_unique_check && row.state == previous.state {
            return Err(CsvSampleError::row(
                index,
                ErrorCode::DatapipeCsvLastUnique,
                "previous_state is identical current state",
            ));
        }
        Ok(())
    }

    fn window_size(&self, index: usize) -> Result<u32, CsvSampleError> {
        self.config
            .processing_policy
            .time_window_size
            .and_then(|size| u32::try_from(size).ok())
            .filter(|size| *size != 0)
            .ok_or_else(|| {
                CsvSampleError::row(
                    index,
                    ErrorCode::DatapipeTimeWindowRequired,
                    "time_window_size is required",
                )
            })
    }

    fn aggregate(&self, index: usize, row: &CsvRow) -> Result<StoredSample, CsvSampleError> {
        let (start, end) = row.window.ok_or_else(|| {
            CsvSampleError::row(
                index,
                ErrorCode::DatapipeCsvDatetimeInvalid,
                "start_window_datetime and end_window_datetime are required",
            )
        })?;
        let error = |code, message: &str| {
            CsvSampleError::row(index, code, format!("For Aggregation: {message}"))
        };
        if start.second() != 0 || end.second() != 0 {
            return Err(error(
                ErrorCode::DatapipeCsvWindowSeconds,
                "start_window_datetime or end_window_datetime have seconds",
            ));
        }
        if end < start {
            return Err(error(
                ErrorCode::DatapipeCsvWindowOrder,
                "end_window_datetime < start_window_datetime",
            ));
        }
        if (row.created - end).abs() >= TimeDelta::seconds(self.minimum_window.into()) {
            return Err(error(
                ErrorCode::DatapipeCsvWindowMinDelta,
                "The difference between create_datetime and end_window_datetime is greater than the minimum time_window_sizes",
            ));
        }
        let seconds = self.window_size(index)?;
        let duration = end - start;
        if duration != TimeDelta::seconds(seconds.into()) {
            let length = CsvState::number_text(duration.as_seconds_f64());
            return Err(error(
                ErrorCode::DatapipeCsvWindowSizeMismatch,
                &format!(
                    "config time_window_size is not {length} end_window_datetime - start_window_datetime"
                ),
            ));
        }
        if let Some((_, previous_end)) = self.previous.as_ref().and_then(|previous| previous.window)
        {
            let spacing = (end - previous_end).as_seconds_f64();
            if spacing % f64::from(seconds) != 0.0 {
                let spacing = CsvState::number_text(spacing);
                return Err(error(
                    ErrorCode::DatapipeCsvPreviousWindowSize,
                    &format!(
                        "config time_window_size is not {spacing} end_window_datetime - previous_end_window_datetime"
                    ),
                ));
            }
        }
        let state = match &row.state {
            CsvState::Number(value) => *value,
            CsvState::Text(value) => value.parse().map_err(|_| {
                CsvSampleError::row(
                    index,
                    ErrorCode::DatapipeCsvStateNotNumber,
                    "state is not a valid floating-point value",
                )
            })?,
        };
        let kind = self
            .config
            .processing_policy
            .aggregation_functions
            .ok_or_else(|| {
                CsvSampleError::row(
                    index,
                    ErrorCode::DatapipeAggregationFunctionsRequired,
                    "aggregation_functions is required for AGGREGATION",
                )
            })?;
        Ok(StoredSample::Aggregation {
            unit_io_uuid: self.unit_io,
            state,
            kind,
            time_window_size: seconds,
            created: row.created.naive_utc(),
            start: start.naive_utc(),
            end: end.naive_utc(),
        })
    }
}

impl FilterRule {
    fn check_csv(&self, index: usize, state: &CsvState) -> Result<(), CsvSampleError> {
        let listed = || state.listed(self.filtering_values.as_deref().unwrap_or_default());
        let error = |code, message| Err(CsvSampleError::row(index, code, message));
        match self.type_value_filtering {
            Some(ListMode::Allow) if !listed() => {
                return error(
                    ErrorCode::DatapipeCsvNotInWhitelist,
                    "state not in whitelist",
                );
            }
            Some(ListMode::Deny) if listed() => {
                return error(ErrorCode::DatapipeCsvInBlacklist, "state in blacklist");
            }
            _ => {}
        }
        let CsvState::Number(number) = state else {
            return Ok(());
        };
        let below = self.threshold_min.is_some_and(|min| *number < min as f64);
        let above = self.threshold_max.is_some_and(|max| *number > max as f64);
        match self.type_value_threshold {
            Some(Threshold::Min) if below => error(
                ErrorCode::DatapipeCsvBelowThreshold,
                "state < threshold_min",
            ),
            Some(Threshold::Max) if above => error(
                ErrorCode::DatapipeCsvAboveThreshold,
                "state > threshold_max",
            ),
            Some(Threshold::Range) if below || above => error(
                ErrorCode::DatapipeCsvOutsideThreshold,
                "state < threshold_min or state > threshold_max",
            ),
            _ => Ok(()),
        }
    }
}
