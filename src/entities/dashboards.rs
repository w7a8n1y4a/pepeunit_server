use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::entities::devices::topics::UnitIo;

pub struct Dashboard {
    pub uuid: Uuid,
    pub grafana_uuid: Uuid,
    pub name: String,
    pub dashboard_url: Option<String>,
    pub inc_last_version: Option<i32>,
    pub sync_status: Option<DashboardStatus>,
    pub sync_error: Option<String>,
    pub sync_last_datetime: Option<NaiveDateTime>,
    pub create_datetime: NaiveDateTime,
    pub creator_uuid: Option<Uuid>,
}

impl Dashboard {
    pub fn new(name: String, creator: Uuid, at: NaiveDateTime) -> Self {
        Self {
            uuid: Uuid::new_v4(),
            grafana_uuid: Uuid::new_v4(),
            name,
            dashboard_url: None,
            inc_last_version: None,
            sync_status: None,
            sync_error: None,
            sync_last_datetime: None,
            create_datetime: at,
            creator_uuid: Some(creator),
        }
    }
}

#[derive(Clone, Copy, Serialize, strum::AsRefStr, strum::EnumString)]
pub enum DashboardStatus {
    Success,
    Processing,
    Error,
}

macro_rules! panel_types {
    ($($variant:ident => $wire:literal),+ $(,)?) => {
        #[derive(Clone, Copy, Deserialize, Serialize)]
        pub enum PanelType {
            $(#[serde(rename = $wire)] $variant),+
        }

        impl PanelType {
            pub const ALL: &[Self] = &[$(Self::$variant),+];

            pub fn as_wire(self) -> &'static str {
                match self {
                    $(Self::$variant => $wire),+
                }
            }

            pub fn from_wire(value: &str) -> Option<Self> {
                Self::ALL.iter().copied().find(|kind| kind.as_wire() == value)
            }
        }
    };
}

panel_types! {
    TimeSeries => "timeseries",
    BarChart => "barchart",
    Stat => "stat",
    Gauge => "gauge",
    BarGauge => "bargauge",
    Table => "table",
    PieChart => "piechart",
    StateTimeline => "state-timeline",
    Heatmap => "heatmap",
    StatusHistory => "status-history",
    Histogram => "histogram",
    Text => "text",
    AlertList => "alertlist",
    DashboardList => "dashlist",
    News => "news",
    AnnotationList => "annolist",
    Candlestick => "candlestick",
    Canvas => "canvas",
    FlameGraph => "flamegraph",
    Geomap => "geomap",
    Logs => "logs",
    HourlyHeatmap => "marcusolsson-hourly-heatmap-panel",
    NodeGraph => "nodeGraph",
    Traces => "traces",
    Trend => "trend",
    XyChart => "xychart",
}

#[derive(Clone, Copy, Serialize, strum::AsRefStr, strum::EnumString)]
#[strum(serialize_all = "lowercase")]
#[serde(rename_all = "lowercase")]
pub enum DatasourceFormat {
    Timeseries,
}

pub struct DashboardPanel {
    pub uuid: Uuid,
    pub kind: PanelType,
    pub title: String,
    pub create_datetime: NaiveDateTime,
    pub creator_uuid: Option<Uuid>,
    pub dashboard_uuid: Uuid,
}

pub struct DashboardPanelView {
    pub panel: DashboardPanel,
    pub unit_ios: Vec<PanelUnitIo>,
}

#[derive(Clone, Copy)]
pub struct PanelUnitIoOptions {
    pub is_last_data: bool,
    pub is_forced_to_json: bool,
}

pub struct PanelUnitIo {
    pub unit_io: UnitIo,
    pub options: PanelUnitIoOptions,
    pub unit_with_unit_io_name: String,
}
