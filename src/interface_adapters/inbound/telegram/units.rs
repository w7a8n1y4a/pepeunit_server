use std::{future::Future, sync::Arc};

use anyhow::{Context, Result};
use chrono::DateTime;
use serde::Serialize;
use uuid::Uuid;

use super::{
    catalog::{detail, detail_buttons, display_bool, display_bytes, display_time, row, rows_table},
    dispatch::{BotDocument, BotOutcome, BotPresentation, DocumentContent},
    transport::{BotReply, Button},
    views::{Callback, Decree, View},
};
use crate::entities::{
    devices::{
        firmware::{BackendCommand, FirmwareTag},
        unit::{FirmwareUpdateStatus, Unit, UnitTelemetry},
    },
    identity::Agent,
};
use crate::interface_adapters::inbound::presentation::table::MonospaceTable;
use crate::use_cases::{
    devices::{
        environment::{EnvironmentStore, FirmwareCredentials, ReadUnitEnvironment},
        firmware::{
            ReadFirmwareTag,
            update::{FirmwareUpdateStore, SendFirmwareUpdate},
        },
        messages::{InputStateStore, SendDeviceMessage, SendInputMessage},
        unit::{ReadUnit, UnitStateCipher},
        unit_management::ListUnitTopics,
    },
    errors::{ApplicationError, FaultKind},
    identity::{authorization::Authorization, telegram::TelegramSettings},
    repositories::{RepositoryTags, mutation::TaggedManifestReader},
};

pub trait UnitBotOperations: Send + Sync {
    fn card(
        &self,
        agent: &Agent,
        uuid: Uuid,
        page: i64,
        settings: &TelegramSettings,
    ) -> impl Future<Output = Result<BotOutcome, ApplicationError>> + Send;
    fn action(
        &self,
        agent: &Agent,
        uuid: Uuid,
        action: &str,
    ) -> impl Future<Output = Result<BotOutcome, ApplicationError>> + Send;
}

pub struct UnitOperations<R, W, M, C, T, P> {
    pub read: ReadUnit<R>,
    pub version: ReadFirmwareTag<R>,
    pub topics: ListUnitTopics<R, W, M>,
    pub messages: Arc<SendInputMessage<R, W, M, P>>,
    pub firmware_update: Arc<SendFirmwareUpdate<R, W, M, P>>,
    pub environment: ReadUnitEnvironment<R, W, M, C, T>,
    pub presentation: Arc<BotPresentation>,
}

struct UnitCard {
    unit: Unit,
    creator: bool,
    selected: Option<FirmwareTag>,
    version_error: Option<String>,
    commands: Vec<BackendCommand>,
}

impl<R, W, M, C, T, P> UnitBotOperations for UnitOperations<R, W, M, C, T, P>
where
    R: EnvironmentStore + FirmwareUpdateStore + InputStateStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
    P: SendDeviceMessage,
{
    async fn card(
        &self,
        agent: &Agent,
        uuid: Uuid,
        page: i64,
        settings: &TelegramSettings,
    ) -> Result<BotOutcome, ApplicationError> {
        let unit = self.read.execute(agent, uuid).await?;
        let creator = Authorization(agent)
            .check_creator(Some(unit.creator_uuid), "Unit")
            .is_ok();
        let mut card = UnitCard {
            unit,
            creator,
            selected: None,
            version_error: None,
            commands: Vec::new(),
        };
        if card.creator {
            match self.version.execute(agent, uuid).await {
                Ok(version) => card.selected = Some(version),
                Err(ApplicationError::Fault(fault))
                    if matches!(fault.kind, FaultKind::GitInvalid) =>
                {
                    card.version_error = Some(fault.message.into_owned());
                }
                Err(error) => return Err(error),
            }
            if card.selected.is_some() {
                let topics = self.topics.execute(agent, uuid).await?;
                card.commands = BackendCommand::ALL
                    .into_iter()
                    .filter(|command| {
                        (*command != BackendCommand::Update || card.unit.selected_asset_available)
                            && topics.input.contains_key(command.topic())
                    })
                    .collect();
            }
        }
        let name: String = card
            .unit
            .name
            .chars()
            .take(settings.entity_header_chars)
            .collect();
        let title = format!("{name} · {}", card.unit.visibility_level.as_wire());
        let keyboard = card.keyboard(page, &self.presentation);
        Ok(detail(title, card.body(), keyboard, None))
    }

    async fn action(
        &self,
        agent: &Agent,
        uuid: Uuid,
        action: &str,
    ) -> Result<BotOutcome, ApplicationError> {
        const ENV_TITLE: &str = "Unit environment";
        match action.parse::<Decree>() {
            Ok(Decree::GetEnv) => {
                let env = self.environment.execute(agent, uuid).await?;
                let mut json = serde_json::Serializer::with_formatter(
                    Vec::new(),
                    serde_json::ser::PrettyFormatter::with_indent(b"    "),
                );
                env.0
                    .serialize(&mut json)
                    .context("Encode Unit environment for Telegram")?;
                let body = String::from_utf8(json.into_inner())
                    .context("Read serialized Unit environment")?;
                if body.encode_utf16().count() <= BotReply::body_budget(ENV_TITLE) {
                    return Ok(BotOutcome::Message(BotReply {
                        title: ENV_TITLE.into(),
                        body,
                        ..BotReply::default()
                    }));
                }
                Ok(BotOutcome::Document(BotDocument {
                    filename: "env.json".into(),
                    content: DocumentContent::Text(body),
                    caption: None,
                }))
            }
            _ => {
                let Some(command) = BackendCommand::from_wire(action) else {
                    return Ok(BotOutcome::Expired);
                };
                let sent = if command == BackendCommand::Update {
                    self.firmware_update.execute(agent, uuid).await?
                } else {
                    let topics = self.topics.execute(agent, uuid).await?;
                    if let Some(input) = topics.input.get(command.topic()) {
                        let state = serde_json::json!({"command": command}).to_string();
                        self.messages.execute(agent, input.uuid, &state).await?;
                        true
                    } else {
                        false
                    }
                };
                if sent {
                    Ok(BotOutcome::Answer(format!(
                        "{} sent to unit.",
                        command.as_wire()
                    )))
                } else {
                    Ok(BotOutcome::Alert(
                        "This command is no longer available. Refresh the unit card.",
                    ))
                }
            }
        }
    }
}

impl UnitCard {
    fn body(&self) -> String {
        let unit = &self.unit;
        let rows = vec![
            row("Auto-update", display_bool(unit.is_auto_update_unit)),
            row("Branch", &unit.target_branch),
            row(
                "Release asset",
                unit.target_firmware_asset.as_deref().unwrap_or("—"),
            ),
        ];
        let mut sections = vec![MonospaceTable::render(&rows, "Unit", [Some(18), Some(38)])];
        if self.selected.is_some() || self.version_error.is_some() {
            sections.push(self.version());
        }
        if let Some(state) = &unit.unit_state {
            let body = Self::state(state);
            if !body.is_empty() {
                sections.push(body);
            }
        }
        sections.join("\n")
    }

    fn version(&self) -> String {
        let unit = &self.unit;
        let current = unit.current_tag_name.as_deref().or_else(|| {
            unit.unit_state
                .as_ref()
                .map(|state| state.pu_tag_version.as_str())
        });
        let target = self
            .selected
            .as_ref()
            .map(|version| version.tag_name.as_str());
        let status = match (
            unit.firmware_update_status,
            unit.current_repository_tag_uuid,
            unit.selected_repository_tag_uuid,
        ) {
            (Some(status), _, _) => status.as_wire(),
            (None, Some(current), Some(target)) if current == target => "Up to date",
            (None, Some(_), Some(_)) => "Update available",
            _ => "Unknown",
        };
        let mut rows = vec![
            row("Device tag", current.unwrap_or("-")),
            row("Selected tag", target.unwrap_or("-")),
            row("Update status", status),
        ];
        if let Some(error) = self
            .version_error
            .as_deref()
            .filter(|error| !error.is_empty())
        {
            rows.push(row("Version error", error));
        }
        match unit.firmware_update_status {
            Some(FirmwareUpdateStatus::RequestSent) => rows.push(row(
                "Requested at",
                display_time(unit.last_firmware_update_datetime),
            )),
            Some(FirmwareUpdateStatus::Error) => {
                if let Some(error) = unit
                    .firmware_update_error
                    .as_deref()
                    .filter(|error| !error.is_empty())
                {
                    rows.push(row("Update error", error));
                }
            }
            _ => {}
        }
        rows_table(&rows, "Firmware")
    }

    fn state(state: &UnitTelemetry) -> String {
        let mut rows = Vec::new();
        if let Some(time) = &state.time {
            if let Some(uptime) = time.uptime {
                rows.push(row("Uptime", Self::display_uptime(uptime)));
            }
            if let Some(millis) = time.current_datetime {
                let at = i64::try_from(millis)
                    .ok()
                    .and_then(DateTime::from_timestamp_millis);
                let value = at.map_or_else(
                    || format!("{millis} ms"),
                    |at| display_time(Some(at.naive_utc())),
                );
                rows.push(row("Device time UTC", value));
            }
        }
        if let Some(memory) = &state.memory {
            for (name, free, size) in [
                ("RAM", memory.ram_free, memory.ram_size),
                ("Flash", memory.flash_free, memory.flash_size),
            ] {
                let used = size
                    .zip(free)
                    .and_then(|(size, free)| size.checked_sub(free));
                for (label, value) in [("total", size), ("free", free), ("used", used)] {
                    if let Some(value) = value {
                        rows.push(row(&format!("{name} {label}"), display_bytes(value as f64)));
                    }
                }
            }
        }
        if let Some(network) = &state.network {
            for (label, value) in [
                ("IP", &network.ip),
                ("Netmask", &network.netmask),
                ("Gateway", &network.gateway),
            ] {
                if let Some(value) = value {
                    rows.push(row(label, value));
                }
            }
        }
        if let Some(cpu) = &state.cpu {
            if let Some(frequency) = cpu.frequency {
                rows.push(row("CPU frequency", format!("{frequency} Hz")));
            }
            if let Some(cores) = cpu.cores {
                rows.push(row("CPU cores", cores));
            }
        }
        rows_table(&rows, "Unit state")
    }

    fn display_uptime(millis: u64) -> String {
        let seconds = millis / 1_000;
        let minutes = seconds / 60;
        let hours = minutes / 60;
        let days = hours / 24;
        format!(
            "{days}d {:02}:{:02}:{:02}",
            hours % 24,
            minutes % 60,
            seconds % 60
        )
    }

    fn keyboard(&self, page: i64, presentation: &BotPresentation) -> Vec<Vec<Button>> {
        let view = View::Unit;
        let uuid = self.unit.uuid;
        let mut keyboard = Vec::new();
        if self.creator {
            keyboard.push(vec![Decree::GetEnv.button(
                view,
                "Get environment",
                Some(uuid),
            )]);
            for group in self.commands.chunks(3) {
                keyboard.push(
                    group
                        .iter()
                        .map(|command| {
                            Button::callback(
                                command.as_wire(),
                                Callback::Action.key(view, format!("{}_{uuid}", command.as_wire())),
                            )
                        })
                        .collect(),
                );
            }
        }
        let mut views = vec![Button::callback(
            "Unit IO",
            Callback::Unit.key(View::UnitIo, uuid.to_string()),
        )];
        if self.creator {
            views.push(Button::callback(
                "Unit logs",
                Callback::Unit.key(View::UnitLog, uuid.to_string()),
            ));
        }
        keyboard.push(views);
        keyboard.push(detail_buttons(
            view,
            uuid,
            page,
            Some(presentation.entity_url("unit", uuid)),
        ));
        keyboard
    }
}
