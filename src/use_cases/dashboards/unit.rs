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
    let mut tiles = vec![tile("About", PanelType::Note, [0, 0, 20, 3])];

    if let Some(state) = state {
        tiles.extend(state_tiles(state));
    }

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
            let mut panel = tile(topic_title(name), kind, [0, 0, 7, 5]);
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

    let available =
        Dashboard::MAX_TILES - tiles.len() - standard.len() - usize::from(log.is_some());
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

    let output_y = if state.is_some() { 17 } else { 3 };
    let command_y = output_y + outputs.len().div_ceil(3) as i32 * 5;
    for (i, mut panel) in outputs.into_iter().enumerate() {
        panel.x = (i % 3) as i32 * 7;
        panel.y = output_y + (i / 3) as i32 * 5;
        panel.w = if i % 3 == 2 { 6 } else { 7 };
        tiles.push(panel);
    }

    let mut bottom = command_y;
    for (column, panels) in [standard, commands].into_iter().enumerate() {
        let mut y = command_y;
        for mut panel in panels {
            panel.x = column as i32 * 10;
            panel.y = y;
            y += panel.h as i32;
            tiles.push(panel);
        }
        bottom = bottom.max(y);
    }
    if let Some(log) = log {
        let mut panel = tile("Logs", PanelType::Logs, [0, bottom, 20, 8]);
        panel.show_time = true;
        panel.sources.push(source(log, None, false));
        tiles.push(panel);
    }
    tiles
}

fn state_tiles(state: Uuid) -> Vec<DashboardTile> {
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
        let mut panel = tile(title, PanelType::Stat, [index as i32 * 5, 3, 5, 3]);
        panel.value_format = format;
        panel.sources.push(source(state, Some(path), true));
        panels.push(panel);
    }
    let mut gauge = tile("RAM used", PanelType::BarGauge, [0, 6, 20, 4]);
    gauge.unit = Some("%".into());
    gauge.min = Some(0.0);
    gauge.max = Some(100.0);
    gauge.x_transform = Some(DashboardValueTransform::Formula {
        formula: "100 * (memory.ram_size - memory.ram_free) / memory.ram_size".into(),
    });
    gauge.sources.push(source(state, None, true));
    panels.push(gauge);
    for (x, title, path) in [
        (0, "Free RAM", "memory.ram_free"),
        (10, "Total RAM", "memory.ram_size"),
    ] {
        let mut chart = tile(title, PanelType::TimeSeries, [x, 10, 10, 7]);
        chart.unit = Some("By".into());
        chart.sources.push(source(state, Some(path), false));
        panels.push(chart);
    }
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
    let height = 3 + buttons.len().div_ceil(3).saturating_sub(1).min(3) as i32;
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
    }
}
