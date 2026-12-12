use chrono::{DateTime, Duration, Utc};
use serde::Serialize;
use strum::EnumString;

#[derive(Clone, Copy, Default, EnumString)]
pub enum DashboardWindow {
    #[strum(serialize = "5m")]
    FiveMinutes,
    #[strum(serialize = "20m")]
    TwentyMinutes,
    #[strum(serialize = "1h")]
    Hour,
    #[default]
    #[strum(serialize = "6h")]
    SixHours,
    #[strum(serialize = "24h")]
    Day,
    #[strum(serialize = "7d")]
    Week,
}

impl DashboardWindow {
    pub fn duration(self) -> Duration {
        match self {
            Self::FiveMinutes => Duration::minutes(5),
            Self::TwentyMinutes => Duration::minutes(20),
            Self::Hour => Duration::hours(1),
            Self::SixHours => Duration::hours(6),
            Self::Day => Duration::days(1),
            Self::Week => Duration::weeks(1),
        }
    }

    pub fn step_seconds(self) -> i64 {
        match self {
            Self::FiveMinutes => 5,
            Self::TwentyMinutes => 10,
            Self::Hour => 15,
            Self::SixHours => 60,
            Self::Day => 300,
            Self::Week => 1800,
        }
    }
}

#[derive(Clone, Copy, EnumString, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum MetricGroup {
    Backend,
    Docker,
    Emqx,
}

#[derive(Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricKind {
    Stat,
    Series,
    Heatmap,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricUnit {
    Bytes,
    BytesPerSecond,
    Count,
    PerSecond,
    Ratio,
    Seconds,
}

#[derive(Serialize)]
pub struct MetricPoint {
    pub timestamp: DateTime<Utc>,
    pub value: f64,
}

#[derive(Serialize)]
pub struct MetricSeries {
    pub name: String,
    pub points: Vec<MetricPoint>,
}

#[derive(Serialize)]
pub struct DashboardMetric {
    pub id: &'static str,
    pub title: &'static str,
    pub group: MetricGroup,
    pub kind: MetricKind,
    pub unit: MetricUnit,
    pub available: bool,
    pub series: Vec<MetricSeries>,
}

#[derive(Clone, Copy, Default, EnumString, PartialEq)]
#[strum(serialize_all = "snake_case")]
pub enum DashboardLogSource {
    #[default]
    Backend,
    Docker,
}

#[derive(Clone, Copy, EnumString, PartialEq)]
#[strum(serialize_all = "snake_case")]
pub enum DashboardLogView {
    Full,
    Grouped,
}

#[derive(Clone, Copy, EnumString, PartialEq)]
#[strum(ascii_case_insensitive, serialize_all = "UPPERCASE")]
pub enum DashboardLogLevel {
    Debug,
    Info,
    #[strum(serialize = "WARNING", serialize = "WARN")]
    Warning,
    Error,
    Critical,
}

impl DashboardLogLevel {
    pub fn label(self) -> &'static str {
        match self {
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warning => "WARNING|WARN",
            Self::Error => "ERROR",
            Self::Critical => "CRITICAL",
        }
    }
}

#[derive(Serialize)]
pub struct DashboardLogEntry {
    pub timestamp: DateTime<Utc>,
    pub container: String,
    pub level: Option<String>,
    pub message: String,
    pub logger: Option<String>,
    pub traceback: Option<String>,
}

#[derive(Serialize)]
pub struct DashboardLogGroup {
    pub level: Option<String>,
    pub message: String,
    pub count: u64,
    pub logger: Option<String>,
    pub traceback: Option<String>,
}

#[derive(Serialize)]
pub struct DashboardLogs {
    pub containers: Vec<String>,
    pub entries: Vec<DashboardLogEntry>,
    pub groups: Vec<DashboardLogGroup>,
    pub truncated: bool,
    pub aggregation_available: bool,
}
