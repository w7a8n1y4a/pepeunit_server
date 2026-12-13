use indexmap::IndexMap;
use num_rational::BigRational;
use serde::{Serialize, Serializer};
use serde_json::{Number, Value};

use super::{
    ActivePeriod, Aggregation, Alerts, DataPipeConfig, FilterRule, Filters, ListMode, Period,
    Policy, PolicyConfig, Threshold, ValueType,
};
use crate::entities::devices::{
    literal::ManifestLiteral,
    payload::{Field, FieldKind},
};
use crate::entities::shared::error_code::ErrorCode;

#[derive(Clone, Copy, Serialize)]
pub enum DataPipeStage {
    ActivePeriod,
    Filters,
    Transformations,
    ProcessingPolicy,
    Alerts,
}

impl DataPipeStage {
    pub fn key(self) -> &'static str {
        match self {
            Self::ActivePeriod => "active_period",
            Self::Filters => "filters",
            Self::Transformations => "transformations",
            Self::ProcessingPolicy => "processing_policy",
            Self::Alerts => "alerts",
        }
    }
}

#[derive(Clone, Serialize)]
pub struct ConfigIssue {
    pub stage: DataPipeStage,
    pub message: String,
    #[serde(rename = "error_code", serialize_with = "error_number")]
    pub code: ErrorCode,
}

impl ConfigIssue {
    pub fn new(stage: DataPipeStage, code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            stage,
            code,
            message: message.into(),
        }
    }
}

fn error_number<S: Serializer>(code: &ErrorCode, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u32(code.number())
}

#[derive(Serialize)]
pub struct DataPipeOptions {
    value_type: FieldKind,
    modes: IndexMap<ValueType, ModeOptions>,
    numeric_filter_range: Option<NumericRange>,
    time_window_sizes: &'static [u32],
}

#[derive(Serialize)]
struct ModeOptions {
    policy_types: &'static [Policy],
    threshold_types: &'static [Threshold],
    aggregation_functions: &'static [Aggregation],
    transformation_fields: &'static [TransformationField],
}

#[derive(Serialize)]
struct NumericRange {
    min: Number,
    max: Number,
}

#[derive(Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TransformationField {
    MultiplicationRatio,
    RoundDecimalPoint,
    SliceStart,
    SliceEnd,
}

impl DataPipeOptions {
    const TEXT_POLICIES: &[Policy] = &[Policy::LastValue, Policy::NRecords, Policy::TimeWindow];
    const NUMBER_FIELDS: &[TransformationField] = &[
        TransformationField::MultiplicationRatio,
        TransformationField::RoundDecimalPoint,
    ];
    const TEXT_FIELDS: &[TransformationField] = &[
        TransformationField::SliceStart,
        TransformationField::SliceEnd,
    ];

    pub fn read(field: &Field, windows: &'static [u32]) -> Self {
        let mut modes = IndexMap::from([(
            ValueType::Text,
            ModeOptions {
                policy_types: Self::TEXT_POLICIES,
                threshold_types: &[],
                aggregation_functions: &[],
                transformation_fields: Self::TEXT_FIELDS,
            },
        )]);
        let numeric_filter_range = field.kind.numeric().then(|| NumericRange {
            min: field.min.clone().unwrap_or_else(|| Number::from(i64::MIN)),
            max: field.max.clone().unwrap_or_else(|| Number::from(i64::MAX)),
        });
        if let Some(range) = &numeric_filter_range {
            modes.insert(
                ValueType::Number,
                ModeOptions {
                    policy_types: &Policy::ALL,
                    threshold_types: range.thresholds(),
                    aggregation_functions: &Aggregation::ALL,
                    transformation_fields: Self::NUMBER_FIELDS,
                },
            );
        }
        Self {
            value_type: field.kind,
            modes,
            numeric_filter_range,
            time_window_sizes: windows,
        }
    }
}

impl NumericRange {
    fn rational(&self) -> Option<(BigRational, BigRational)> {
        Some((
            ManifestLiteral::number(&Value::Number(self.min.clone()))?,
            ManifestLiteral::number(&Value::Number(self.max.clone()))?,
        ))
    }

    fn thresholds(&self) -> &'static [Threshold] {
        let Some((min, max)) = self.rational() else {
            return &[];
        };
        match min.ceil().cmp(&max.floor()) {
            std::cmp::Ordering::Less => &Threshold::ALL,
            std::cmp::Ordering::Equal => &[Threshold::Min, Threshold::Max],
            std::cmp::Ordering::Greater => &[],
        }
    }
}

impl Period {
    pub const ALL: [Self; 4] = [
        Self::Permanent,
        Self::FromDate,
        Self::ToDate,
        Self::DateRange,
    ];
}

impl ListMode {
    pub const ALL: [Self; 2] = [Self::Allow, Self::Deny];
    fn name(self) -> &'static str {
        match self {
            Self::Allow => "WhiteList",
            Self::Deny => "BlackList",
        }
    }
}

impl Threshold {
    pub const ALL: [Self; 3] = [Self::Min, Self::Max, Self::Range];
}

impl DataPipeConfig {
    pub fn check(
        &self,
        max_payload: i64,
        windows: &'static [u32],
        field: Option<&Field>,
    ) -> Vec<ConfigIssue> {
        let rules = [
            self.active_period.check(),
            self.filters.check(max_payload),
            self.processing_policy.check(windows),
            self.alerts
                .as_ref()
                .and_then(|alerts| alerts.check(self.filters.type_input_value)),
        ];
        let issues: Vec<_> = rules.into_iter().flatten().collect();
        if let Some(field) = field.filter(|_| issues.is_empty()) {
            return self.check_field(DataPipeOptions::read(field, windows));
        }
        issues
    }

    fn check_field(&self, options: DataPipeOptions) -> Vec<ConfigIssue> {
        use DataPipeStage as Stage;
        let input = self.filters.type_input_value;
        let mode = options.modes.get(&input);
        let mut issues = Vec::new();
        if mode.is_none() {
            issues.push(ConfigIssue::new(
                Stage::Filters,
                ErrorCode::DatapipeIoTypeMismatch,
                format!(
                    "Number mode requires int or float UnitIO. This UnitIO is {}.",
                    options.value_type.name()
                ),
            ));
        } else if input == ValueType::Number {
            if let Some(range) = options.numeric_filter_range {
                self.filters.check_range(range, &mut issues);
            }
        } else if self.filters.rules.type_value_threshold.is_some() {
            issues.push(ConfigIssue::new(
                Stage::Filters,
                ErrorCode::DatapipeThresholdNotForText,
                "type_value_threshold is not applicable to Text input",
            ));
        }
        let policies = mode.map_or(DataPipeOptions::TEXT_POLICIES, |mode| mode.policy_types);
        if !policies.contains(&self.processing_policy.policy_type) {
            issues.push(ConfigIssue::new(
                Stage::ProcessingPolicy,
                ErrorCode::DatapipeIoTypeMismatch,
                "Aggregation requires Number mode and an int or float UnitIO",
            ));
        }
        if let Some(transformations) = &self.transformations {
            if (mode.is_none() || input != ValueType::Number)
                && (transformations.round_decimal_point.is_some()
                    || transformations.multiplication_ratio.is_some())
            {
                issues.push(ConfigIssue::new(
                    Stage::Transformations,
                    ErrorCode::DatapipeIoTypeMismatch,
                    "Multiplication and rounding require Number mode and an int or float UnitIO",
                ));
            }
            if input != ValueType::Text
                && (transformations.slice_start.is_some() || transformations.slice_end.is_some())
            {
                issues.push(ConfigIssue::new(
                    Stage::Transformations,
                    ErrorCode::DatapipeIoTypeMismatch,
                    "Slicing requires Text mode",
                ));
            }
        }
        issues
    }
}

impl ActivePeriod {
    fn check(&self) -> Option<ConfigIssue> {
        let (code, message) = match (&self.period, self.start, self.end) {
            (Period::FromDate, None, _) => (
                ErrorCode::DatapipeActiveFromDateStart,
                "start must be provided for FROM_DATE",
            ),
            (Period::ToDate, _, None) => (
                ErrorCode::DatapipeActiveToDateEnd,
                "end must be provided for TO_DATE",
            ),
            (Period::DateRange, None, _) | (Period::DateRange, _, None) => (
                ErrorCode::DatapipeActiveRangeBounds,
                "start and end must be provided for DATE_RANGE",
            ),
            (Period::DateRange, Some(start), Some(end)) if start >= end => (
                ErrorCode::DatapipeActiveRangeOrder,
                "start must be before end for DATE_RANGE",
            ),
            _ => return None,
        };
        Some(ConfigIssue::new(DataPipeStage::ActivePeriod, code, message))
    }
}

impl FilterRule {
    fn check(&self, input: ValueType, stage: DataPipeStage) -> Option<ConfigIssue> {
        if let Some(items) = self
            .filtering_values
            .as_ref()
            .filter(|_| self.type_value_filtering.is_some())
        {
            let wrong = match input {
                ValueType::Number if items.iter().any(|item| !item.is_number()) => Some((
                    ErrorCode::DatapipeFilterValuesNumber,
                    "filtering_values must be numeric for NUMBER input",
                )),
                ValueType::Text if items.iter().any(|item| !item.is_string()) => Some((
                    ErrorCode::DatapipeFilterValuesText,
                    "filtering_values must be strings for TEXT input",
                )),
                _ => None,
            };
            if let Some((code, message)) = wrong {
                return Some(ConfigIssue::new(stage, code, message));
            }
        }
        if input != ValueType::Number {
            return None;
        }
        let (code, message) = match (
            self.type_value_threshold,
            self.threshold_min,
            self.threshold_max,
        ) {
            (Some(Threshold::Min), None, _) => (
                ErrorCode::DatapipeThresholdMinRequired,
                "threshold_min is required for MIN threshold",
            ),
            (Some(Threshold::Max), _, None) => (
                ErrorCode::DatapipeThresholdMaxRequired,
                "threshold_max is required for MAX threshold",
            ),
            (Some(Threshold::Range), None, _) | (Some(Threshold::Range), _, None) => (
                ErrorCode::DatapipeThresholdRangeRequired,
                "Both threshold_min and threshold_max are required for RANGE threshold",
            ),
            (Some(Threshold::Range), Some(min), Some(max)) if min >= max => (
                ErrorCode::DatapipeThresholdRangeOrder,
                "threshold_min must be less than threshold_max",
            ),
            _ => return None,
        };
        Some(ConfigIssue::new(stage, code, message))
    }
}

impl Filters {
    fn check(&self, max_payload: i64) -> Option<ConfigIssue> {
        self.rules
            .check(self.type_input_value, DataPipeStage::Filters)
            .or_else(|| {
                (self.max_size > max_payload).then(|| {
                    ConfigIssue::new(
                        DataPipeStage::Filters,
                        ErrorCode::DatapipeMaxSize,
                        format!("max_size must be <= {max_payload}"),
                    )
                })
            })
    }

    fn check_range(&self, range: NumericRange, issues: &mut Vec<ConfigIssue>) {
        let Some((min, max)) = range.rational() else {
            return;
        };
        let mut check = |name: &str, value: &Value| {
            if ManifestLiteral::number(value).is_some_and(|value| value < min || value > max) {
                issues.push(ConfigIssue::new(
                    DataPipeStage::Filters,
                    ErrorCode::DatapipeIoRangeMismatch,
                    format!(
                        "{name} must be within the UnitIO range [{}, {}]",
                        range.min, range.max
                    ),
                ));
            }
        };
        if self.rules.type_value_filtering.is_some() {
            for (index, value) in self.rules.filtering_values.iter().flatten().enumerate() {
                check(&format!("filtering_values[{index}]"), value);
            }
        }
        if matches!(
            self.rules.type_value_threshold,
            Some(Threshold::Min | Threshold::Range)
        ) && let Some(value) = self.rules.threshold_min
        {
            check("threshold_min", &Value::from(value));
        }
        if matches!(
            self.rules.type_value_threshold,
            Some(Threshold::Max | Threshold::Range)
        ) && let Some(value) = self.rules.threshold_max
        {
            check("threshold_max", &Value::from(value));
        }
    }
}

impl PolicyConfig {
    const MAX_RECORDS: i64 = 1024;

    fn check(&self, windows: &[u32]) -> Option<ConfigIssue> {
        let (code, message) = match self.policy_type {
            Policy::LastValue => return None,
            Policy::NRecords => match self.n_records_count {
                None => (
                    ErrorCode::DatapipeNRecordsRequired,
                    "n_records_count is required for N_RECORDS".into(),
                ),
                Some(value) if !(1..=Self::MAX_RECORDS).contains(&value) => (
                    ErrorCode::DatapipeNRecordsRange,
                    format!(
                        "n_records_count must be between 1 and {}",
                        Self::MAX_RECORDS
                    ),
                ),
                _ => return None,
            },
            Policy::TimeWindow | Policy::Aggregation => match self.time_window_size {
                None => (
                    ErrorCode::DatapipeTimeWindowRequired,
                    "time_window_size is required".into(),
                ),
                Some(value)
                    if !u32::try_from(value).is_ok_and(|value| windows.contains(&value)) =>
                {
                    (
                        ErrorCode::DatapipeTimeWindowInvalid,
                        format!("Invalid time_window_size. Must be one of: {windows:?}"),
                    )
                }
                _ if self.policy_type == Policy::Aggregation
                    && self.aggregation_functions.is_none() =>
                {
                    (
                        ErrorCode::DatapipeAggregationFunctionsRequired,
                        "aggregation_functions is required for AGGREGATION".into(),
                    )
                }
                _ => return None,
            },
        };
        Some(ConfigIssue::new(
            DataPipeStage::ProcessingPolicy,
            code,
            message,
        ))
    }
}

impl Alerts {
    fn check(&self, input: ValueType) -> Option<ConfigIssue> {
        let stage = DataPipeStage::Alerts;
        if let Some(mode) = self.rules.type_value_filtering
            && self
                .rules
                .filtering_values
                .as_ref()
                .is_none_or(Vec::is_empty)
        {
            return Some(ConfigIssue::new(
                stage,
                ErrorCode::DatapipeFilteringValuesRequired,
                format!("filtering_values is required for {} filtering", mode.name()),
            ));
        }
        if input == ValueType::Text && self.rules.type_value_threshold.is_some() {
            return Some(ConfigIssue::new(
                stage,
                ErrorCode::DatapipeThresholdNotForText,
                "type_value_threshold is not applicable to TEXT input",
            ));
        }
        self.rules.check(input, stage)
    }
}
