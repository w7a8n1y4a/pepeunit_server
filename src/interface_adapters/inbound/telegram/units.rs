use std::{future::Future, sync::Arc};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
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
    const NETWORK_FIELDS: [&str; 4] = ["IP", "Subnet", "Gateway", "DNS"];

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
        let current = unit
            .current_tag_name
            .as_deref()
            .or_else(|| unit.unit_state.as_ref()?.pu_tag_version.as_deref());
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
        let mut rows: Vec<_> = Self::NETWORK_FIELDS
            .into_iter()
            .zip(&state.ifconfig)
            .map(|(label, value)| {
                let value = match value {
                    Value::Null => "-".into(),
                    Value::String(text) => text.clone(),
                    Value::Bool(value) => display_bool(*value).into(),
                    value => value.to_string(),
                };
                row(label, value)
            })
            .collect();
        for (label, value, bytes) in [
            ("Frequency", state.freq, false),
            ("Allocated RAM", state.mem_alloc, true),
            ("Free RAM", state.mem_free, true),
        ] {
            if let Some(value) = value.filter(|value| value.is_finite()) {
                rows.push(row(
                    label,
                    if bytes {
                        display_bytes(value)
                    } else {
                        format!("{value:.1}")
                    },
                ));
            }
        }
        if let Some(millis) = state.millis.filter(|value| value.is_finite())
            && let Some(time) = Self::display_millis(millis as i64)
        {
            rows.push(row("Time / uptime", time));
        }
        if let Some(leading) = state.statvfs.get(..4) {
            let fields = leading
                .iter()
                .map(Value::as_f64)
                .collect::<Option<Vec<_>>>();
            if let Some(fields) = fields {
                let [_, fragment, blocks, free] = fields[..] else {
                    unreachable!("POSIX filesystem counters")
                };
                let total = fragment * blocks;
                let free = fragment * free;
                rows.extend([
                    row("Flash total", display_bytes(total)),
                    row("Flash free", display_bytes(free)),
                    row("Flash used", display_bytes(total - free)),
                ]);
            }
        }
        rows_table(&rows, "Unit state")
    }

    fn display_millis(millis: i64) -> Option<String> {
        const UNIX_MILLIS_THRESHOLD: i64 = 1_000_000_000_000;
        if millis > UNIX_MILLIS_THRESHOLD {
            let time: DateTime<Utc> = DateTime::from_timestamp_millis(millis)?;
            return Some(display_time(Some(time.naive_utc())));
        }
        let seconds = millis.div_euclid(1_000);
        let minutes = seconds.div_euclid(60);
        let hours = minutes.div_euclid(60);
        let days = hours.div_euclid(24);
        Some(format!(
            "{days}d {:02}:{:02}:{:02}",
            hours.rem_euclid(24),
            minutes.rem_euclid(60),
            seconds.rem_euclid(60)
        ))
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
