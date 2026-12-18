use std::collections::HashMap;

use chrono::Utc;
use serde_json::json;
use uuid::Uuid;

use super::{DashboardStore, management::validate_tiles};
use crate::entities::{
    dashboards::{
        Dashboard, DashboardControl, DashboardControlButton, DashboardControlMode, DashboardSource,
        DashboardStatFormat, DashboardTile, DashboardValueTransform, PanelType,
    },
    devices::{
        firmware::BackendCommand, manifest::Manifest, payload::FieldKind, topics::Direction,
    },
    identity::{Agent, UserRole},
    shared::error_code::ErrorCode,
};
use crate::use_cases::{
    devices::{
        messages::{BYTES_PER_KIB, InputStateStore, InspectInputState},
        unit::unit_not_found,
        unit_management::{ReadSelectedManifest, UnitManagementStore},
    },
    errors::ApplicationError,
    identity::authorization::Authorization,
    repositories::{RepositoryTags, mutation::TaggedManifestReader},
    telemetry::{pipe_documents::require_data_pipe, samples::SampleUnits},
};

const BOARD_WIDTH: i32 = 24;
const ABOUT_HEIGHT: i32 = 3;
const STANDARD_COMMAND_WIDTH: i32 = 5;
const COMMAND_HEIGHT: i32 = 3;
const STATE_STATS_HEIGHT: i32 = 3;
const RAM_HEIGHT: i32 = 4;
const LOG_HEIGHT: i32 = 8;

pub struct CreateUnitDashboard<R, W, M> {
    pub store: R,
    pub selected: ReadSelectedManifest<W, M>,
}

impl<R, W, M> CreateUnitDashboard<R, W, M>
where
    R: DashboardStore + UnitManagementStore + InputStateStore + SampleUnits,
    W: RepositoryTags,
    M: TaggedManifestReader,
{
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<Dashboard, ApplicationError> {
        let auth = Authorization(agent);
        let user = auth.user(UserRole::User)?;
        require_data_pipe(&self.store).await?;
        let unit = self.store.unit(uuid).await?.ok_or_else(unit_not_found)?;
        auth.check_creator(Some(unit.creator_uuid), "Unit")?;
        let (_, manifest) = self.selected.for_unit(&unit).await?;
        let topics = self.store.topic_uuids(unit.uuid).await?;
        let limit = i64::from(self.store.mqtt_payload_kib().await?.max(0)) * BYTES_PER_KIB;
        let mut dashboard = Dashboard::new(
            dashboard_name(&unit.name, " dashboard"),
            user.uuid,
            Utc::now().naive_utc(),
        );
        dashboard.tiles = unit_dashboard_tiles(&manifest, &topics, |io, topic, payload| {
            let declaration = &manifest.topics(Direction::Input)[topic];
            InspectInputState::<R, W, M>::validate_payload(io, declaration, payload, limit).is_ok()
        });
        validate_tiles(&self.store, &mut dashboard.tiles).await?;
        match self.store.insert_dashboard(dashboard.clone()).await {
            Err(error)
                if error.error_code() == Some(ErrorCode::DashboardNameNotUnique.number()) =>
            {
                let suffix = format!(" dashboard ({})", &dashboard.uuid.simple().to_string()[..8]);
                dashboard.name = dashboard_name(&unit.name, &suffix);
                self.store.insert_dashboard(dashboard).await
            }
            result => result,
        }
    }
}

fn dashboard_name(unit: &str, suffix: &str) -> String {
    let unit: String = unit
        .trim()
        .chars()
        .filter(|character| !character.is_control())
        .take(120 - suffix.chars().count())
        .collect();
    format!("{}{suffix}", unit.trim_end())
}

pub(crate) fn unit_dashboard_tiles(
    manifest: &Manifest,
    topics: &HashMap<(Direction, String), Uuid>,
    valid_payload: impl Fn(Uuid, &str, &str) -> bool,
) -> Vec<DashboardTile> {
    let uuid = |direction, name: &str| topics.get(&(direction, name.to_owned())).copied();
    let state = uuid(Direction::Output, "state");
    let log = uuid(Direction::Output, "log");
    let mut tiles = vec![tile(
        "About",
        PanelType::Note,
        [0, 0, BOARD_WIDTH, ABOUT_HEIGHT],
    )];

    let inputs = manifest.topics(Direction::Input);
    let mut standard = Vec::new();
    let mut omitted = false;
    for (command, title) in [
        (BackendCommand::Reset, "Reset"),
        (BackendCommand::EnvUpdate, "Update environment"),
        (BackendCommand::Update, "Update firmware"),
        (BackendCommand::IoTopicsUpdate, "Update I/O topics"),
        (BackendCommand::LogSync, "Sync logs"),
    ] {
        let topic = command.topic();
        let Some(io) = uuid(Direction::Input, topic).filter(|_| inputs.contains_key(topic)) else {
            continue;
        };
        let firmware = command == BackendCommand::Update;
        let mut buttons = Vec::new();
        if !firmware {
            let payload = json!({"command": command.as_wire()}).to_string();
            if !valid_payload(io, topic, &payload) {
                omitted = true;
                continue;
            }
            buttons.push(button(title, &payload));
        }
        standard.push(control(title, io, buttons, firmware));
    }
    let content_y = place_overview(&mut tiles, standard, state, log);

    let mut outputs: Vec<_> = manifest.topics(Direction::Output).iter().collect();
    outputs.sort_unstable_by_key(|(name, _)| *name);
    let mut outputs = outputs
        .into_iter()
        .filter(|(name, _)| !manifest.is_reserved(Direction::Output, name))
        .filter_map(|(name, declaration)| {
            let io = uuid(Direction::Output, name)?;
            let field = &declaration.field;
            let kind = match field.kind {
                FieldKind::Object | FieldKind::Array | FieldKind::Bytes | FieldKind::Any => {
                    PanelType::Text
                }
                _ => PanelType::Stat,
            };
            let height = if kind == PanelType::Stat { 3 } else { 6 };
            let mut panel = tile(topic_title(name), kind, [0, 0, 8, height]);
            panel.unit = field.unit.as_ref().map(|unit| {
                unit.chars()
                    .filter(|value| !value.is_control())
                    .take(32)
                    .collect()
            });
            panel.sources.push(source(io, None, true));
            Some(panel)
        })
        .collect::<Vec<_>>();

    let mut inputs: Vec<_> = inputs.iter().collect();
    inputs.sort_unstable_by_key(|(name, _)| *name);
    let mut commands = Vec::new();
    let mut command_bytes = Dashboard::MAX_DOCUMENT_BYTES - Dashboard::MAX_TILES * 1024;
    for (name, declaration) in inputs {
        if manifest.is_reserved_input(name) || declaration.example_payloads.is_empty() {
            continue;
        }
        let Some(io) = uuid(Direction::Input, name) else {
            continue;
        };
        let buttons: Vec<_> = declaration
            .example_payloads
            .iter()
            .filter_map(|(label, payload)| {
                if payload.len() <= DashboardControl::MAX_PAYLOAD_BYTES
                    && valid_payload(io, name, payload)
                {
                    Some(button(label.trim(), payload))
                } else {
                    omitted = true;
                    None
                }
            })
            .collect();
        for chunk in buttons.chunks(DashboardControl::MAX_BUTTONS) {
            let panel = control(topic_title(name), io, chunk.to_vec(), false);
            match serde_json::to_vec(&panel) {
                Ok(document) if document.len() <= command_bytes => {
                    command_bytes -= document.len();
                    commands.push(panel);
                }
                _ => omitted = true,
            }
        }
    }

    let available = Dashboard::MAX_TILES - tiles.len();
    if commands.len() + outputs.len() > available {
        omitted = true;
        let command_slots = commands
            .len()
            .min(available - outputs.len().min(available / 2));
        commands.truncate(command_slots);
        outputs.truncate(available - commands.len());
    }
    tiles[0].note = Some(if omitted {
        "This dashboard was generated from unit.yml. Some topics or commands exceed dashboard or instance limits."
    } else {
        "This dashboard was generated from unit.yml."
    }.into());

    let columns = commands.len().div_ceil(3).clamp(2, 4);
    let output_y = place_rows(&mut tiles, commands, content_y, columns);
    let (values, mut documents): (Vec<_>, Vec<_>) = outputs
        .into_iter()
        .partition(|panel| panel.kind == PanelType::Stat);
    let document_y = place_rows(&mut tiles, values, output_y, 4);
    if documents.len() <= 2 {
        for panel in &mut documents {
            panel.h = 8;
        }
    }
    let columns = documents.len().div_ceil(2).clamp(2, 4);
    place_rows(&mut tiles, documents, document_y, columns);
    tiles
}

fn place_overview(
    tiles: &mut Vec<DashboardTile>,
    standard: Vec<DashboardTile>,
    state: Option<Uuid>,
    log: Option<Uuid>,
) -> i32 {
    if state.is_none() && log.is_none() {
        return place_rows(tiles, standard, ABOUT_HEIGHT, 3);
    }
    let count = standard.len() as i32;
    let state_height = state.map_or(0, |_| STATE_STATS_HEIGHT + RAM_HEIGHT);
    let log_in_overview = log.is_some() && (count == 0 || count >= 3 || state.is_none());
    let log_height = if log_in_overview { LOG_HEIGHT } else { 0 };
    let height = (count * COMMAND_HEIGHT).max(state_height + log_height);
    let state_x = if count == 0 {
        0
    } else {
        STANDARD_COMMAND_WIDTH
    };
    let right_width = BOARD_WIDTH - state_x;
    for (i, mut panel) in standard.into_iter().enumerate() {
        let top = height * i as i32 / count;
        let bottom = height * (i as i32 + 1) / count;
        panel.x = 0;
        panel.y = ABOUT_HEIGHT + top;
        panel.w = STANDARD_COMMAND_WIDTH as u32;
        panel.h = (bottom - top) as u32;
        tiles.push(panel);
    }
    if let Some(state) = state {
        let height = if log_in_overview {
            state_height
        } else {
            height
        };
        tiles.extend(state_tiles(state, state_x, right_width, height));
    }
    let mut bottom = ABOUT_HEIGHT + height;
    if let Some(log) = log {
        let (x, y, width, height) = if log_in_overview {
            (
                state_x,
                ABOUT_HEIGHT + state_height,
                right_width,
                height - state_height,
            )
        } else {
            let y = bottom;
            bottom += LOG_HEIGHT;
            (0, y, BOARD_WIDTH, LOG_HEIGHT)
        };
        let mut panel = tile("Logs", PanelType::Logs, [x, y, width, height]);
        panel.show_time = true;
        panel.sources.push(source(log, None, false));
        tiles.push(panel);
    }
    bottom
}

fn place_rows(
    tiles: &mut Vec<DashboardTile>,
    panels: Vec<DashboardTile>,
    mut y: i32,
    columns: usize,
) -> i32 {
    let mut panels = panels.into_iter();
    let rows = panels.len().div_ceil(columns);
    for remaining_rows in (1..=rows).rev() {
        let count = panels.len().div_ceil(remaining_rows);
        let row: Vec<_> = panels.by_ref().take(count).collect();
        let height = row.iter().map(|panel| panel.h).max().unwrap_or(0);
        for (i, mut panel) in row.into_iter().enumerate() {
            let x = BOARD_WIDTH * i as i32 / count as i32;
            let end = BOARD_WIDTH * (i as i32 + 1) / count as i32;
            panel.x = x;
            panel.y = y;
            panel.w = (end - x) as u32;
            panel.h = height;
            tiles.push(panel);
        }
        y += height as i32;
    }
    y
}

fn state_tiles(state: Uuid, x: i32, width: i32, height: i32) -> Vec<DashboardTile> {
    let mut panels = Vec::new();
    for (index, (title, path, format)) in [
        (
            "Device time",
            "time.current_datetime",
            Some(DashboardStatFormat::DatetimeMillis),
        ),
        (
            "Uptime",
            "time.uptime",
            Some(DashboardStatFormat::DurationMillis),
        ),
        ("IP address", "network.ip", None),
        ("Version", "pu_tag_version", None),
    ]
    .into_iter()
    .enumerate()
    {
        let start = (width * index as i32 + 3) / 4;
        let end = (width * (index as i32 + 1) + 3) / 4;
        let mut panel = tile(
            title,
            PanelType::Stat,
            [x + start, ABOUT_HEIGHT, end - start, STATE_STATS_HEIGHT],
        );
        panel.value_format = format;
        panel.sources.push(source(state, Some(path), true));
        panels.push(panel);
    }
    let mut gauge = tile(
        "RAM used",
        PanelType::BarGauge,
        [
            x,
            ABOUT_HEIGHT + STATE_STATS_HEIGHT,
            width,
            height - STATE_STATS_HEIGHT,
        ],
    );
    gauge.unit = Some("%".into());
    gauge.min = Some(0.0);
    gauge.max = Some(100.0);
    gauge.x_transform = Some(DashboardValueTransform::Formula {
        formula: "100 * (memory.ram_size - memory.ram_free) / memory.ram_size".into(),
    });
    gauge.sources.push(source(state, None, true));
    panels.push(gauge);
    panels
}

fn topic_title(name: &str) -> String {
    let mut chars = name.chars();
    chars
        .next()
        .into_iter()
        .flat_map(char::to_uppercase)
        .chain(chars.map(|character| if character == '_' { ' ' } else { character }))
        .take(120)
        .collect()
}

fn source(uuid: Uuid, path: Option<&str>, last_only: bool) -> DashboardSource {
    DashboardSource {
        unit_io_uuid: uuid,
        last_only,
        field_path: path.map(str::to_owned),
    }
}

fn button(label: &str, payload: &str) -> DashboardControlButton {
    DashboardControlButton {
        label: label.into(),
        payload: payload.into(),
        color: None,
        linked_commands: Vec::new(),
    }
}

fn control(
    title: impl Into<String>,
    io: Uuid,
    buttons: Vec<DashboardControlButton>,
    firmware: bool,
) -> DashboardTile {
    let height = COMMAND_HEIGHT + buttons.len().div_ceil(3).saturating_sub(1).min(3) as i32;
    let mut panel = tile(title, PanelType::Controls, [0, 0, 10, height]);
    panel.control = Some(DashboardControl {
        unit_io_uuid: io,
        mode: if firmware {
            DashboardControlMode::FirmwareUpdate
        } else {
            DashboardControlMode::Buttons
        },
        buttons,
        number: None,
        message_codec: None,
    });
    panel
}

fn tile(title: impl Into<String>, kind: PanelType, [x, y, w, h]: [i32; 4]) -> DashboardTile {
    DashboardTile {
        uuid: Uuid::new_v4(),
        title: title.into(),
        kind,
        x,
        y,
        w: w as u32,
        h: h as u32,
        unit: None,
        min: None,
        max: None,
        statistic: Default::default(),
        value_format: None,
        show_time: false,
        show_source: false,
        colors: None,
        control: None,
        link: None,
        image_format: None,
        note: None,
        x_transform: None,
        y_transform: None,
        sources: Vec::new(),
        pending_bindings: Vec::new(),
    }
}
