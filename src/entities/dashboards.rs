use std::collections::BTreeSet;

use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::devices::{payload::Codec, topics::Direction};

#[derive(Clone)]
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
    pub const DEFAULT_RANGE: u32 = 6 * 60 * 60;
    pub const DEFAULT_REFRESH: u32 = 30;
    pub const MINIMUM_RANGE: u32 = 60;
    pub const MAXIMUM_RANGE: u32 = 90 * 24 * 3600;
    pub const MAX_TILES: usize = 32;
    pub const MAX_DOCUMENT_BYTES: usize = 512 * 1024;
    pub const MAX_CONFIGURATION_BYTES: usize = 2 * 1024 * 1024;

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

pub struct DashboardSummary {
    pub dashboard: Dashboard,
    pub preview: Vec<DashboardPreviewTile>,
}

#[derive(Serialize)]
pub struct DashboardPreviewTile {
    #[serde(rename = "type")]
    pub kind: PanelType,
    pub x: i32,
    pub y: i32,
    pub w: u32,
    pub h: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub colors: Option<DashboardTileColors>,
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
    Image,
    Controls,
    Link,
    Note,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DashboardStatistic {
    #[default]
    Last,
    Count,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DashboardImageFormat {
    Png,
    Jpeg,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq, Serialize)]
pub enum DashboardStatFormat {
    #[serde(rename = "datetime-ms")]
    DatetimeMillis,
    #[serde(rename = "duration-ms")]
    DurationMillis,
}

pub(crate) const fn table_column_visible_by_default() -> bool {
    true
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardTileColors {
    pub start: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end: Option<String>,
}

impl DashboardTileColors {
    fn valid(&self) -> bool {
        is_hex_color(&self.start) && self.end.as_deref().is_none_or(is_hex_color)
    }
}

fn is_hex_color(color: &str) -> bool {
    color
        .strip_prefix('#')
        .is_some_and(|hex| hex.len() == 6 && hex.as_bytes().iter().all(u8::is_ascii_hexdigit))
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DashboardControlMode {
    Buttons,
    Toggle,
    Select,
    Number,
    Message,
    #[serde(rename = "firmware-update")]
    FirmwareUpdate,
}

#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardControlButton {
    pub label: String,
    pub payload: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub color: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub linked_commands: Vec<DashboardControlCommand>,
}

#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardControlCommand {
    pub unit_io_uuid: Uuid,
    pub payload: String,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardControlNumber {
    pub minimum: f64,
    pub maximum: f64,
    pub step: f64,
    pub initial: f64,
    #[serde(default)]
    pub integer: bool,
}

impl DashboardControlNumber {
    fn is_valid(self) -> bool {
        const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;
        let values = [self.minimum, self.maximum, self.step, self.initial];
        let span = self.maximum - self.minimum;
        values.iter().all(|value| value.is_finite())
            && span.is_finite()
            && self.step > 0.0
            && self.minimum < self.minimum + self.step
            && self.step <= span
            && (span / self.step).is_finite()
            && (self.minimum..=self.maximum).contains(&self.initial)
            && (!self.integer
                || values
                    .iter()
                    .all(|value| value.abs() <= MAX_SAFE_INTEGER && value.fract() == 0.0))
    }

    pub fn validation_payloads(self) -> [String; 4] {
        [
            self.minimum,
            self.maximum,
            self.initial,
            self.minimum + self.step,
        ]
        .map(|value| value.to_string())
    }
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardControl {
    pub unit_io_uuid: Uuid,
    pub mode: DashboardControlMode,
    pub buttons: Vec<DashboardControlButton>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub number: Option<DashboardControlNumber>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_codec: Option<Codec>,
}

impl DashboardControl {
    pub(crate) const MAX_BUTTONS: usize = 16;
    pub(crate) const MAX_PAYLOAD_BYTES: usize = 4096;
    const MAX_LINKED_COMMANDS: usize = 8;

    fn validate(&self) -> Result<(), &'static str> {
        if self.unit_io_uuid.is_nil() {
            return Err("A control tile needs an input");
        }
        if self.mode == DashboardControlMode::FirmwareUpdate {
            return if self.buttons.is_empty()
                && self.number.is_none()
                && self.message_codec.is_none()
            {
                Ok(())
            } else {
                Err("A firmware update control uses only an input")
            };
        }
        if self.mode == DashboardControlMode::Message {
            return if self.buttons.is_empty()
                && self.number.is_none()
                && self.message_codec.is_some()
            {
                Ok(())
            } else {
                Err("A message control needs an input codec and no buttons or range")
            };
        }
        if self.message_codec.is_some() {
            return Err("An input codec is used only by message controls");
        }
        if self.mode == DashboardControlMode::Number {
            return if self.buttons.is_empty() && self.number.is_some_and(|number| number.is_valid())
            {
                Ok(())
            } else {
                Err("A numeric control needs a valid range and no buttons")
            };
        }
        if self.number.is_some() || !(1..=Self::MAX_BUTTONS).contains(&self.buttons.len()) {
            return Err("A control tile needs an input and 1–16 buttons");
        }
        if self.mode == DashboardControlMode::Toggle
            && !matches!(self.buttons.as_slice(), [off, on] if off.payload != on.payload)
        {
            return Err("A toggle needs two different payloads for its off and on positions");
        }
        if self.buttons.iter().any(|button| {
            !Dashboard::permitted_name(&button.label) || button.label.trim().is_empty()
        }) {
            return Err("Each button needs a label of 1–120 characters");
        }
        if self
            .buttons
            .iter()
            .any(|button| button.payload.len() > Self::MAX_PAYLOAD_BYTES)
        {
            return Err("A button payload can contain up to 4096 bytes");
        }
        if self.buttons.iter().any(|button| {
            button
                .color
                .as_deref()
                .is_some_and(|color| !is_hex_color(color))
        }) {
            return Err("Button colors must use #RRGGBB hex notation");
        }
        if self.buttons.iter().any(|button| {
            button.linked_commands.len() > Self::MAX_LINKED_COMMANDS
                || button.linked_commands.iter().any(|command| {
                    command.unit_io_uuid.is_nil() || command.payload.len() > Self::MAX_PAYLOAD_BYTES
                })
        }) {
            return Err("A button can link up to eight commands with valid inputs and payloads");
        }
        Ok(())
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardLink {
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

impl DashboardLink {
    const MAX_URL_BYTES: usize = 2048;

    fn validate(&self) -> Result<(), &'static str> {
        if !Self::valid_url(&self.url) {
            return Err("A link must point to an application path, a tile, or an HTTP(S) address");
        }
        if self
            .label
            .as_ref()
            .is_some_and(|label| !Dashboard::permitted_name(label) || label.trim().is_empty())
        {
            return Err("A link label can contain 1–120 characters");
        }
        Ok(())
    }

    fn valid_url(value: &str) -> bool {
        if value.len() > Self::MAX_URL_BYTES
            || value.contains(|ch: char| ch.is_control() || ch.is_whitespace() || ch == '\\')
        {
            return false;
        }
        if let Some(uuid) = value.strip_prefix("#tile=") {
            return Uuid::parse_str(uuid)
                .is_ok_and(|parsed| !parsed.is_nil() && parsed.hyphenated().to_string() == uuid);
        }
        if value.starts_with('/') {
            return !value.starts_with("//");
        }
        value
            .strip_prefix("https://")
            .or_else(|| value.strip_prefix("http://"))
            .is_some_and(|authority| !authority.starts_with('/'))
            && url::Url::parse(value).is_ok_and(|url| {
                url.has_host() && url.username().is_empty() && url.password().is_none()
            })
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum DashboardValueTransform {
    Formula { formula: String },
    Unit { unit: String },
}

impl DashboardValueTransform {
    const FORMULA_LIMIT: usize = 256;

    fn validate(&self) -> Result<(), &'static str> {
        match self {
            Self::Formula { formula }
                if formula.trim().is_empty()
                    || formula.chars().count() > Self::FORMULA_LIMIT
                    || formula.chars().any(char::is_control) =>
            {
                Err("A dashboard formula must contain 1–256 characters")
            }
            Self::Unit { unit }
                if unit.is_empty()
                    || unit.chars().count() > DashboardTile::UNIT_LIMIT
                    || unit.chars().any(|ch| ch.is_control() || ch.is_whitespace()) =>
            {
                Err("A target UCUM unit must contain 1–32 characters without spaces")
            }
            _ => Ok(()),
        }
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_format: Option<DashboardStatFormat>,
    #[serde(default = "table_column_visible_by_default")]
    pub show_time: bool,
    #[serde(default)]
    pub show_source: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub colors: Option<DashboardTileColors>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control: Option<DashboardControl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<DashboardLink>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_format: Option<DashboardImageFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub x_transform: Option<DashboardValueTransform>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub y_transform: Option<DashboardValueTransform>,
    pub sources: Vec<DashboardSource>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_bindings: Vec<DashboardBindingHint>,
}

#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardBindingHint {
    pub key: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub direction: Option<Direction>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit_name: Option<String>,
}

impl DashboardBindingHint {
    const TOPIC_LIMIT: usize = 512;
    const REPOSITORY_URL_LIMIT: usize = 2048;
    const NAME_LIMIT: usize = 256;

    fn valid_text(&self) -> bool {
        [
            (&self.topic, Self::TOPIC_LIMIT),
            (&self.repository_url, Self::REPOSITORY_URL_LIMIT),
            (&self.repository_name, Self::NAME_LIMIT),
            (&self.unit_name, Self::NAME_LIMIT),
        ]
        .into_iter()
        .all(|(field, maximum)| Self::permitted_text(field.as_deref(), maximum))
    }

    pub(crate) fn discard_invalid_text(mut self) -> Self {
        for (field, maximum) in [
            (&mut self.topic, Self::TOPIC_LIMIT),
            (&mut self.repository_url, Self::REPOSITORY_URL_LIMIT),
            (&mut self.repository_name, Self::NAME_LIMIT),
            (&mut self.unit_name, Self::NAME_LIMIT),
        ] {
            if !Self::permitted_text(field.as_deref(), maximum) {
                *field = None;
            }
        }
        self
    }

    fn permitted_text(value: Option<&str>, maximum: usize) -> bool {
        value.is_none_or(|value| {
            !value.trim().is_empty()
                && value.chars().count() <= maximum
                && !value.chars().any(char::is_control)
        })
    }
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
    const NOTE_LIMIT: usize = 4096;

    pub(crate) fn binding_is_pending(&self, uuid: Uuid) -> bool {
        self.pending_bindings
            .iter()
            .any(|binding| binding.key == uuid)
    }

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
        if self.colors.as_ref().is_some_and(|colors| !colors.valid()) {
            return Err("Tile colors must use #RRGGBB hex notation");
        }
        if self.sources.len() > source_limit {
            return Err("The tile has too many data sources");
        }
        if self.statistic == DashboardStatistic::Count && self.kind != PanelType::Stat {
            return Err("The sample count requires a stat tile");
        }
        if self.value_format.is_some()
            && (self.kind != PanelType::Stat || self.statistic != DashboardStatistic::Last)
        {
            return Err("A value format requires a last-value stat tile");
        }
        if self.image_format.is_some() && self.kind != PanelType::Image {
            return Err("An image format requires an image tile");
        }
        if self.y_transform.is_some() && self.kind != PanelType::XyChart {
            return Err("A Y-axis transform requires an XY chart");
        }
        if let Some(transform) = &self.x_transform {
            if matches!(
                self.kind,
                PanelType::Controls | PanelType::Link | PanelType::Note | PanelType::Image
            ) {
                return Err("An X-axis transform requires a data visualization");
            }
            transform.validate()?;
        }
        if let Some(transform) = &self.y_transform {
            transform.validate()?;
        }
        match (self.kind, &self.note) {
            (PanelType::Note, Some(note))
                if self.sources.is_empty()
                    && !note.trim().is_empty()
                    && note.chars().count() <= Self::NOTE_LIMIT
                    && !note
                        .chars()
                        .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\r' | '\t')) => {}
            (PanelType::Note, _) => {
                return Err("A note tile needs 1–4096 characters of text and no data sources");
            }
            (_, Some(_)) => return Err("Note text requires a note tile"),
            _ => {}
        }
        match (self.kind, &self.control, &self.link) {
            (PanelType::Controls, Some(control), None) if self.sources.is_empty() => {
                control.validate()?;
            }
            (PanelType::Link, None, Some(link)) if self.sources.is_empty() => link.validate()?,
            (PanelType::Controls | PanelType::Link, _, _) => {
                return Err("Control and link tiles need matching settings and no data sources");
            }
            (_, Some(_), _) | (_, _, Some(_)) => {
                return Err("Control and link settings require their matching tile type");
            }
            (PanelType::Image, _, _) if self.sources.len() != 1 => {
                return Err("An image tile needs one data source");
            }
            _ => {}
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
        self.validate_pending_bindings(&sources)
    }

    fn validate_pending_bindings(&self, sources: &BTreeSet<Uuid>) -> Result<(), &'static str> {
        if self.pending_bindings.is_empty() {
            return Ok(());
        }
        let controls = self.control.as_ref().map(|control| {
            std::iter::once(control.unit_io_uuid)
                .chain(control.buttons.iter().flat_map(|button| {
                    button
                        .linked_commands
                        .iter()
                        .map(|command| command.unit_io_uuid)
                }))
                .collect::<BTreeSet<_>>()
        });
        let mut seen = BTreeSet::new();
        for hint in &self.pending_bindings {
            let referenced = match &controls {
                Some(controls) => {
                    hint.direction != Some(Direction::Output) && controls.contains(&hint.key)
                }
                None => sources.contains(&hint.key),
            };
            if !referenced || !seen.insert(hint.key) || !hint.valid_text() {
                return Err(
                    "Each pending binding needs a distinct tile source or input and valid hints",
                );
            }
        }
        Ok(())
    }
}
