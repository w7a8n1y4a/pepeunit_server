use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, TimeDelta, Utc};
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::Serialize;
use serde_json::{Number, Value};
use tokio::sync::OnceCell;
use uuid::Uuid;

use super::{
    DashboardPreview, DashboardStore,
    management::{
        dashboard_source, invalid_dashboard, read_dashboard, valid_time_range, validate_tiles,
    },
};
use crate::entities::{
    dashboards::{Dashboard, DashboardSource, DashboardStatistic, DashboardTile, PanelType},
    devices::topics::UnitIo,
    identity::Agent,
    telemetry::{
        data_pipe::{Policy, ValueType},
        samples::{SampleTime, StoredSample},
    },
};
use crate::use_cases::{
    errors::{ApplicationError, Fault},
    pagination::{Page, SortOrder},
    telemetry::{
        pipe_documents::{DataPipeDocuments, require_active, require_config, require_data_pipe},
        samples::{
            CHART_POINT_BYTES, SampleFilter, SampleHistory, SampleUnits, read_chart_sample_rows,
            read_sample_rows,
        },
    },
};

#[derive(Serialize)]
pub struct DashboardData {
    pub tiles: Vec<TileData>,
}

#[derive(Serialize)]
pub struct TileData {
    pub uuid: Uuid,
    pub series: Vec<SeriesData>,
}

#[derive(Serialize)]
pub struct SeriesData {
    pub unit_io_uuid: Uuid,
    pub name: String,
    pub data_type: &'static str,
    pub points: Vec<DashboardPoint>,
    pub sample_count: Option<i64>,
    pub truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Serialize)]
pub struct DashboardPoint {
    pub time: i64,
    pub value: Value,
    #[serde(skip)]
    omitted: bool,
}

impl DashboardPoint {
    fn from_record(record: StoredSample, kind: ValueType) -> Self {
        let (at, state, kind, size) = match record {
            StoredSample::LastValue { state, updated, .. } => {
                let size = state.len();
                (updated, state, kind, size)
            }
            StoredSample::NRecords { record, .. } | StoredSample::TimeWindow { record, .. } => (
                record.created,
                record.state,
                record.kind,
                record.size as usize,
            ),
            StoredSample::Aggregation { state, end, .. } => {
                return Self {
                    time: end.and_utc().timestamp_millis(),
                    value: Number::from_f64(state).map_or(Value::Null, Value::Number),
                    omitted: false,
                };
            }
        };
        let omitted = size > CHART_POINT_BYTES;
        if omitted {
            return Self {
                time: at.and_utc().timestamp_millis(),
                value: Value::Null,
                omitted,
            };
        }
        let value = match kind {
            ValueType::Number => {
                let state = state.trim();
                serde_json::from_str::<Number>(state)
                    .ok()
                    .or_else(|| state.parse::<f64>().ok().and_then(Number::from_f64))
                    .map_or(Value::Null, Value::Number)
            }
            ValueType::Text => Value::String(state),
        };
        Self {
            time: at.and_utc().timestamp_millis(),
            value,
            omitted,
        }
    }
}

struct SeriesSlot {
    tile: usize,
    order: usize,
    source: DashboardSource,
}

struct ReadSeries {
    name: String,
    kind: ValueType,
    points: Vec<DashboardPoint>,
    sample_count: Option<i64>,
    truncated: bool,
}

struct SeriesSource {
    io: UnitIo,
    name: String,
    policy: Policy,
    kind: ValueType,
}

impl ReadSeries {
    fn for_sources(&self, slots: &[SeriesSlot]) -> Vec<SeriesData> {
        let project_fields = slots.iter().any(|slot| slot.source.field_path.is_some());
        let mut projected: Vec<_> = slots
            .iter()
            .map(|_| Vec::with_capacity(self.points.len()))
            .collect();
        for point in &self.points {
            let json = if project_fields {
                point
                    .value
                    .as_str()
                    .and_then(|value| serde_json::from_str::<Value>(value).ok())
            } else {
                None
            };
            for (slot, points) in slots.iter().zip(&mut projected) {
                let value = match &slot.source.field_path {
                    Some(path) => json
                        .as_ref()
                        .and_then(|json| read_field(json, path))
                        .cloned()
                        .unwrap_or(Value::Null),
                    None => point.value.clone(),
                };
                points.push(DashboardPoint {
                    time: point.time,
                    value,
                    omitted: point.omitted,
                });
            }
        }
        slots
            .iter()
            .zip(projected)
            .map(|(slot, points)| self.for_source(&slot.source, points))
            .collect()
    }

    fn for_source(&self, source: &DashboardSource, points: Vec<DashboardPoint>) -> SeriesData {
        let data_type = match points.iter().rev().find(|point| !point.value.is_null()) {
            Some(point) => match &point.value {
                Value::Number(_) => "number",
                Value::String(_) => "string",
                Value::Bool(_) => "boolean",
                Value::Object(_) => "object",
                Value::Array(_) => "array",
                Value::Null => unreachable!(),
            },
            None if self.kind == ValueType::Number => "number",
            None => "string",
        };
        let name = match &source.field_path {
            Some(path) => format!("{}.{}", self.name, path),
            None => self.name.clone(),
        };
        SeriesData {
            unit_io_uuid: source.unit_io_uuid,
            name,
            data_type,
            points,
            sample_count: self.sample_count,
            truncated: self.truncated,
            error: None,
        }
    }
}

fn read_field<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    path.split('.')
        .try_fold(value, |value, segment| match value {
            Value::Array(values) => values.get(segment.parse::<usize>().ok()?),
            _ => value.get(segment),
        })
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum SeriesMode {
    History,
    Last,
    Count,
}

impl SeriesMode {
    fn for_source(tile: &DashboardTile, source: &DashboardSource) -> Self {
        if tile.statistic == DashboardStatistic::Count {
            Self::Count
        } else if source.last_only || tile.kind == PanelType::Image {
            Self::Last
        } else {
            Self::History
        }
    }
}

struct DashboardWindow {
    from: NaiveDateTime,
    to: NaiveDateTime,
    limit: i32,
    text_limit: i32,
}

impl DashboardWindow {
    fn from_query(
        from: Option<i64>,
        to: Option<i64>,
        time_range_seconds: u32,
        tiles: &[DashboardTile],
    ) -> Result<Self, Fault> {
        const TEXT_BYTES: usize = 8 * 1024 * 1024;
        let now = Utc::now();
        let to = match to {
            Some(to) => DateTime::from_timestamp_millis(to)
                .ok_or_else(|| invalid_dashboard("Invalid end of the dashboard time range"))?
                .min(now),
            None => now,
        };
        let from = match from {
            Some(from) => DateTime::from_timestamp_millis(from)
                .ok_or_else(|| invalid_dashboard("Invalid start of the dashboard time range"))?,
            None => to
                .checked_sub_signed(TimeDelta::seconds(i64::from(time_range_seconds)))
                .ok_or_else(|| invalid_dashboard("Invalid start of the dashboard time range"))?,
        };
        if from.timestamp() < 0
            || from >= to
            || to - from > TimeDelta::seconds(i64::from(Dashboard::MAXIMUM_RANGE))
        {
            return Err(invalid_dashboard("Invalid dashboard time range"));
        }
        let source_count = tiles
            .iter()
            .map(|tile| tile.sources.len())
            .sum::<usize>()
            .max(1);
        let limit = (8192 / source_count).clamp(1, 512);
        let text_limit = (TEXT_BYTES / CHART_POINT_BYTES / source_count).clamp(1, limit);
        Ok(Self {
            from: from.naive_utc(),
            to: to.naive_utc(),
            limit: limit as i32,
            text_limit: text_limit as i32,
        })
    }

    fn filter(&self, uuid: Uuid, policy: Policy) -> SampleFilter {
        let mut filter = SampleFilter::latest(uuid, policy);
        let from = Some(SampleTime {
            local: self.from,
            offset: None,
        });
        let to = Some(SampleTime {
            local: self.to,
            offset: None,
        });
        if policy == Policy::Aggregation {
            filter.start_aggregation = from;
            filter.end_aggregation = to;
        } else {
            filter.created_from = from;
            filter.created_until = to;
        }
        filter.order = SortOrder::Descending;
        filter
    }

    fn includes(&self, point: &DashboardPoint) -> bool {
        (self.from.and_utc().timestamp_millis()..=self.to.and_utc().timestamp_millis())
            .contains(&point.time)
    }
}

pub struct ReadDashboardData<R, H, D> {
    pub store: R,
    pub history: H,
    pub documents: D,
    pub maximum_days: u32,
}

impl<R: DashboardStore + SampleUnits, H: SampleHistory, D: DataPipeDocuments>
    ReadDashboardData<R, H, D>
{
    const CONCURRENT_SERIES: usize = 4;

    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        from: Option<i64>,
        to: Option<i64>,
    ) -> Result<DashboardData, ApplicationError> {
        require_data_pipe(&self.store).await?;
        let dashboard = read_dashboard(&self.store, agent, uuid).await?;
        self.read_tiles(
            agent,
            dashboard.tiles,
            dashboard.time_range_seconds,
            from,
            to,
        )
        .await
    }

    pub async fn preview(
        &self,
        agent: &Agent,
        uuid: Uuid,
        mut draft: DashboardPreview,
        from: Option<i64>,
        to: Option<i64>,
    ) -> Result<DashboardData, ApplicationError> {
        require_data_pipe(&self.store).await?;
        read_dashboard(&self.store, agent, uuid).await?;
        if !valid_time_range(draft.time_range_seconds) {
            return Err(invalid_dashboard("Invalid dashboard time range").into());
        }
        validate_tiles(&self.store, &mut draft.tiles).await?;
        self.read_tiles(agent, draft.tiles, draft.time_range_seconds, from, to)
            .await
    }

    async fn read_tiles(
        &self,
        agent: &Agent,
        mut draft_tiles: Vec<DashboardTile>,
        time_range_seconds: u32,
        from: Option<i64>,
        to: Option<i64>,
    ) -> Result<DashboardData, ApplicationError> {
        draft_tiles.retain(|tile| tile.pending_bindings.is_empty());
        let window = DashboardWindow::from_query(from, to, time_range_seconds, &draft_tiles)?;
        let window = &window;
        let mut sources = HashMap::<_, HashMap<_, Vec<_>>>::new();
        for (index, tile) in draft_tiles.iter().enumerate() {
            for (order, source) in tile.sources.iter().enumerate() {
                sources
                    .entry(source.unit_io_uuid)
                    .or_default()
                    .entry(SeriesMode::for_source(tile, source))
                    .or_default()
                    .push(SeriesSlot {
                        tile: index,
                        order,
                        source: source.clone(),
                    });
            }
        }
        let projected: Vec<_> = stream::iter(sources)
            .flat_map(|(uuid, modes)| {
                let metadata = Arc::new(OnceCell::new());
                stream::iter(modes)
                    .map(move |(mode, slots)| (uuid, mode, slots, Arc::clone(&metadata)))
            })
            .map(|(uuid, mode, slots, metadata)| async move {
                let source = metadata
                    .get_or_try_init(|| async {
                        match self.read_source(agent, uuid).await {
                            Ok(source) => Ok(Ok(source)),
                            Err(ApplicationError::Fault(fault)) => {
                                Ok(Err(fault.message.into_owned()))
                            }
                            Err(error) => Err(error),
                        }
                    })
                    .await?;
                let result = match source {
                    Ok(source) => match self.read_series(source, mode, window).await {
                        Ok(series) => Ok(series),
                        Err(ApplicationError::Fault(fault)) => Err(fault.message.into_owned()),
                        Err(error) => return Err(error),
                    },
                    Err(message) => Err(message.clone()),
                };
                let series = match result {
                    Ok(values) => values.for_sources(&slots),
                    Err(message) => slots
                        .iter()
                        .map(|_| SeriesData {
                            unit_io_uuid: uuid,
                            name: uuid.to_string(),
                            data_type: "unknown",
                            points: Vec::new(),
                            sample_count: None,
                            truncated: false,
                            error: Some(message.clone()),
                        })
                        .collect(),
                };
                Ok(slots.into_iter().zip(series))
            })
            .buffer_unordered(Self::CONCURRENT_SERIES)
            .try_collect()
            .await?;
        let mut by_tile: Vec<_> = draft_tiles
            .iter()
            .map(|tile| Vec::with_capacity(tile.sources.len()))
            .collect();
        for (slot, series) in projected.into_iter().flatten() {
            by_tile[slot.tile].push((slot.order, series));
        }
        let tiles = draft_tiles
            .into_iter()
            .zip(by_tile)
            .filter(|(tile, _)| tile.kind != PanelType::Note)
            .map(|(tile, mut series)| {
                series.sort_unstable_by_key(|(order, _)| *order);
                TileData {
                    uuid: tile.uuid,
                    series: series.into_iter().map(|(_, series)| series).collect(),
                }
            })
            .collect();
        Ok(DashboardData { tiles })
    }

    async fn read_source(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<SeriesSource, ApplicationError> {
        let io = dashboard_source(&self.store, agent, uuid).await?;
        require_active(&io)?;
        let config = self.documents.load(require_config(&io)?)?;
        let policy = config.policy();
        let kind = if policy == Policy::Aggregation {
            ValueType::Number
        } else {
            config.input_type()
        };
        let name = self.store.unit_name(io.unit_uuid).await?.map_or_else(
            || io.topic_name.clone(),
            |unit_name| format!("{} · {}", unit_name, io.topic_name),
        );
        Ok(SeriesSource {
            io,
            name,
            policy,
            kind,
        })
    }

    async fn read_series(
        &self,
        source: &SeriesSource,
        mode: SeriesMode,
        window: &DashboardWindow,
    ) -> Result<ReadSeries, ApplicationError> {
        let SeriesSource { io, name, .. } = source;
        let policy = source.policy;
        let kind = source.kind;
        let mut filter = window.filter(io.uuid, policy);
        if mode == SeriesMode::Last {
            filter.created_from = None;
            filter.start_aggregation = None;
        }
        let page = Page {
            offset: 0,
            limit: match mode {
                SeriesMode::History => window.limit,
                SeriesMode::Last => 1,
                SeriesMode::Count => 0,
            },
        };
        if mode == SeriesMode::Count && policy != Policy::LastValue {
            let cutoff = window
                .from
                .max(window.to - TimeDelta::days(i64::from(self.maximum_days)));
            let count = self
                .history
                .list_samples(filter, Some(cutoff), page)
                .await?
                .total_count;
            return Ok(ReadSeries {
                name: name.clone(),
                kind,
                points: Vec::new(),
                sample_count: Some(count),
                truncated: false,
            });
        }
        let (records, sampled) = if mode == SeriesMode::History {
            let limit = if kind == ValueType::Text {
                window.text_limit
            } else {
                window.limit
            };
            read_chart_sample_rows(&self.history, io, filter, self.maximum_days, limit).await?
        } else {
            (
                read_sample_rows(&self.history, io, filter, page, self.maximum_days).await?,
                false,
            )
        };
        let mut points = records
            .into_iter()
            .map(|record| DashboardPoint::from_record(record, kind))
            .filter(|point| {
                if mode == SeriesMode::Last {
                    point.time <= window.to.and_utc().timestamp_millis()
                } else {
                    window.includes(point)
                }
            })
            .collect::<Vec<_>>();
        let count = (mode == SeriesMode::Count).then_some(points.len() as i64);
        let truncated = sampled || points.iter().any(|point| point.omitted);
        if mode == SeriesMode::Count {
            points.clear();
        }
        points.sort_by_key(|point| point.time);
        Ok(ReadSeries {
            name: name.clone(),
            kind,
            points,
            sample_count: count,
            truncated,
        })
    }
}
