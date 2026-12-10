use std::collections::BTreeSet;

use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub struct Dashboard {
    pub uuid: Uuid,
    pub name: String,
    pub create_datetime: NaiveDateTime,
    pub creator_uuid: Option<Uuid>,
    pub revision: i32,
    pub time_range_seconds: u32,
    pub refresh_seconds: u32,
    pub tiles: Vec<DashboardTile>,
}

impl Dashboard {
    pub const DEFAULT_RANGE: u32 = 3600;
    pub const DEFAULT_REFRESH: u32 = 30;
    pub const MINIMUM_RANGE: u32 = 60;
    pub const MAXIMUM_RANGE: u32 = 90 * 24 * 3600;

    pub fn new(name: String, creator: Uuid, at: NaiveDateTime) -> Self {
        Self {
            uuid: Uuid::new_v4(),
            name,
            create_datetime: at,
            creator_uuid: Some(creator),
            revision: 0,
            time_range_seconds: Self::DEFAULT_RANGE,
            refresh_seconds: Self::DEFAULT_REFRESH,
            tiles: Vec::new(),
        }
    }

    pub fn permitted_name(name: &str) -> bool {
        !name.is_empty() && name.chars().count() <= 120 && !name.chars().any(char::is_control)
    }
}

#[derive(
    Clone, Copy, PartialEq, Eq, Deserialize, Serialize, strum::AsRefStr, strum::EnumString,
)]
#[serde(rename_all = "kebab-case")]
#[strum(serialize_all = "kebab-case")]
pub enum PanelType {
    #[serde(rename = "timeseries")]
    #[strum(serialize = "timeseries")]
    TimeSeries,
    #[serde(rename = "barchart")]
    #[strum(serialize = "barchart")]
    BarChart,
    Stat,
    Gauge,
    #[serde(rename = "bargauge")]
    #[strum(serialize = "bargauge")]
    BarGauge,
    Table,
    #[serde(rename = "piechart")]
    #[strum(serialize = "piechart")]
    PieChart,
    StateTimeline,
    Heatmap,
    StatusHistory,
    Histogram,
    Text,
    Candlestick,
    Logs,
    HourlyHeatmap,
    Trend,
    #[serde(rename = "xychart")]
    #[strum(serialize = "xychart")]
    XyChart,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DashboardStatistic {
    #[default]
    Last,
    Count,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardTile {
    pub uuid: Uuid,
    pub title: String,
    #[serde(rename = "type")]
    pub kind: PanelType,
    pub x: i32,
    pub y: i32,
    pub w: u32,
    pub h: u32,
    pub unit: Option<String>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    #[serde(default)]
    pub statistic: DashboardStatistic,
    pub sources: Vec<DashboardSource>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardSource {
    pub unit_io_uuid: Uuid,
    pub last_only: bool,
    pub field_path: Option<String>,
}

impl DashboardTile {
    const COORDINATE_LIMIT: i32 = 1024;
    const SIZE_LIMIT: u32 = 24;
    const UNIT_LIMIT: usize = 32;

    pub fn validate(&self, source_limit: usize) -> Result<(), &'static str> {
        if self.uuid.is_nil() || !Dashboard::permitted_name(&self.title) {
            return Err("Each tile must have an identifier and a title of 1–120 characters");
        }
        let coordinates = -Self::COORDINATE_LIMIT..=Self::COORDINATE_LIMIT;
        let sizes = 1..=Self::SIZE_LIMIT;
        if !coordinates.contains(&self.x)
            || !coordinates.contains(&self.y)
            || !sizes.contains(&self.w)
            || !sizes.contains(&self.h)
        {
            return Err("Tile coordinates or dimensions are outside the allowed grid");
        }
        if self.unit.as_ref().is_some_and(|unit| {
            unit.chars().count() > Self::UNIT_LIMIT || unit.chars().any(char::is_control)
        }) {
            return Err("A unit of measurement can contain up to 32 characters");
        }
        if self.min.is_some_and(|min| !min.is_finite())
            || self.max.is_some_and(|max| !max.is_finite())
            || self.min.zip(self.max).is_some_and(|(min, max)| min >= max)
        {
            return Err("The minimum axis value must be less than the maximum");
        }
        if self.sources.len() > source_limit {
            return Err("The tile has too many data sources");
        }
        if self.statistic == DashboardStatistic::Count && self.kind != PanelType::Stat {
            return Err("The sample count requires a stat tile");
        }
        let mut sources = BTreeSet::new();
        if self.sources.iter().any(|source| {
            source.unit_io_uuid.is_nil()
                || !sources.insert(source.unit_io_uuid)
                || source.field_path.as_ref().is_some_and(|path| {
                    path.len() > 256
                        || path.chars().any(char::is_control)
                        || path.split('.').any(str::is_empty)
                })
        }) {
            return Err("Each tile must have distinct sources and valid field paths");
        }
        Ok(())
    }
}
