use std::{future::Future, sync::Arc};

use anyhow::{Context, Result};
use chrono::DateTime;
use serde::Serialize;
use uuid::Uuid;

use super::{
    catalog::{detail, detail_buttons, display_bool, display_bytes, display_time, row, rows_table},
    dispatch::{BotDocument, BotOutcome, BotPresentation, DocumentContent},
    transport::{BotDisplay, BotReply, Button},
    views::{Callback, Decree, View},
};
use crate::entities::{
    devices::{
        firmware::{BackendCommand, FirmwareTag},
        unit::{FirmwareUpdateStatus, Unit, UnitTelemetry},
    },
    identity::Agent,
    language::Language,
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
    identity::authorization::Authorization,
    repositories::{RepositoryTags, mutation::TaggedManifestReader},
};

pub trait UnitBotOperations: Send + Sync {
    fn card(
        &self,
        agent: &Agent,
        uuid: Uuid,
        page: i64,
        display: BotDisplay<'_>,
    ) -> impl Future<Output = Result<BotOutcome, ApplicationError>> + Send;
    fn action(
        &self,
        agent: &Agent,
        uuid: Uuid,
        action: &str,
        lang: Language,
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
        display: BotDisplay<'_>,
    ) -> Result<BotOutcome, ApplicationError> {
        let BotDisplay {
            settings,
            language: lang,
        } = display;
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
                    card.version_error = Some(lang.fault(fault.code, fault.message.as_ref()));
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
        let title = format!("{name} · {}", lang.visibility(card.unit.visibility_level));
        let keyboard = card.keyboard(page, &self.presentation, lang);
        Ok(detail(title, card.body(lang), keyboard, None))
    }

    async fn action(
        &self,
        agent: &Agent,
        uuid: Uuid,
        action: &str,
        lang: Language,
    ) -> Result<BotOutcome, ApplicationError> {
        let env_title = lang.text("Unit environment", "Окружение аппарата");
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
                if body.encode_utf16().count() <= BotReply::body_budget(env_title) {
                    return Ok(BotOutcome::Message(BotReply {
                        title: env_title.into(),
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
                    Ok(BotOutcome::Answer(lang.command_sent(command)))
                } else {
                    Ok(BotOutcome::Alert(lang.text(
                        "This command is no longer available. Refresh the unit card.",
                        "Команда больше недоступна. Обновите карточку аппарата.",
                    )))
                }
            }
        }
    }
}

impl UnitCard {
    fn body(&self, lang: Language) -> String {
        let unit = &self.unit;
        let rows = vec![
            row(
                lang.text("Auto-update", "Автообновление"),
                display_bool(lang, unit.is_auto_update_unit),
            ),
            row(lang.text("Branch", "Ветка"), &unit.target_branch),
            row(
                lang.text("Release asset", "Файл релиза"),
                unit.target_firmware_asset.as_deref().unwrap_or("—"),
            ),
        ];
        let mut sections = vec![MonospaceTable::render(
            &rows,
            lang.text("Unit", "Аппарат"),
            [Some(18), Some(38)],
        )];
        if self.selected.is_some() || self.version_error.is_some() {
            sections.push(self.version(lang));
        }
        if let Some(state) = &unit.unit_state {
            let body = Self::state(state, lang);
            if !body.is_empty() {
                sections.push(body);
            }
        }
        sections.join("\n")
    }

    fn version(&self, lang: Language) -> String {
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
            (Some(status), _, _) => lang.firmware_status(status),
            (None, Some(current), Some(target)) if current == target => {
                lang.text("Up to date", "Актуальна")
            }
            (None, Some(_), Some(_)) => lang.text("Update available", "Есть обновление"),
            _ => lang.text("Unknown", "Неизвестно"),
        };
        let mut rows = vec![
            row(
                lang.text("Device tag", "Тег аппарата"),
                current.unwrap_or("-"),
            ),
            row(
                lang.text("Selected tag", "Выбранный тег"),
                target.unwrap_or("-"),
            ),
            row(lang.text("Update status", "Обновление"), status),
        ];
        if let Some(error) = self
            .version_error
            .as_deref()
            .filter(|error| !error.is_empty())
        {
            rows.push(row(lang.text("Version error", "Ошибка версии"), error));
        }
        match unit.firmware_update_status {
            Some(FirmwareUpdateStatus::RequestSent) => rows.push(row(
                lang.text("Requested at", "Время запроса"),
                display_time(unit.last_firmware_update_datetime),
            )),
            Some(FirmwareUpdateStatus::Error) => {
                if let Some(error) = unit
                    .firmware_update_error
                    .as_deref()
                    .filter(|error| !error.is_empty())
                {
                    rows.push(row(
                        lang.text("Update error", "Ошибка обновл."),
                        lang.firmware_error(error),
                    ));
                }
            }
            _ => {}
        }
        rows_table(&rows, lang.text("Firmware", "Прошивка"))
    }

    fn state(state: &UnitTelemetry, lang: Language) -> String {
        let mut rows = Vec::new();
        if let Some(time) = &state.time {
            if let Some(uptime) = time.uptime {
                rows.push(row(
                    lang.text("Uptime", "Время работы"),
                    Self::display_uptime(uptime, lang),
                ));
            }
            if let Some(millis) = time.current_datetime {
                let at = i64::try_from(millis)
                    .ok()
                    .and_then(DateTime::from_timestamp_millis);
                let value = at.map_or_else(
                    || format!("{millis} {}", lang.text("ms", "мс")),
                    |at| display_time(Some(at.naive_utc())),
                );
                rows.push(row(lang.text("Device time UTC", "Время UTC"), value));
            }
        }
        if let Some(memory) = &state.memory {
            for (name, free, size) in [
                (lang.text("RAM", "ОЗУ"), memory.ram_free, memory.ram_size),
                (
                    lang.text("Flash", "Флеш"),
                    memory.flash_free,
                    memory.flash_size,
                ),
            ] {
                let used = size
                    .zip(free)
                    .and_then(|(size, free)| size.checked_sub(free));
                for (label, value) in [
                    (lang.text("total", "всего"), size),
                    (lang.text("free", "свободно"), free),
                    (lang.text("used", "занято"), used),
                ] {
                    if let Some(value) = value {
                        rows.push(row(
                            &format!("{name} {label}"),
                            display_bytes(lang, value as f64),
                        ));
                    }
                }
            }
        }
        if let Some(network) = &state.network {
            for (label, value) in [
                ("IP", &network.ip),
                (lang.text("Netmask", "Маска сети"), &network.netmask),
                (lang.text("Gateway", "Шлюз"), &network.gateway),
            ] {
                if let Some(value) = value {
                    rows.push(row(label, value));
                }
            }
        }
        if let Some(cpu) = &state.cpu {
            if let Some(frequency) = cpu.frequency {
                rows.push(row(
                    lang.text("CPU frequency", "Частота ЦП"),
                    format!("{frequency} {}", lang.text("Hz", "Гц")),
                ));
            }
            if let Some(cores) = cpu.cores {
                rows.push(row(lang.text("CPU cores", "Ядра ЦП"), cores));
            }
        }
        rows_table(&rows, lang.text("Unit state", "Состояние аппарата"))
    }

    fn display_uptime(millis: u64, lang: Language) -> String {
        let seconds = millis / 1_000;
        let minutes = seconds / 60;
        let hours = minutes / 60;
        let days = hours / 24;
        format!(
            "{days}{} {:02}:{:02}:{:02}",
            lang.text("d", " д."),
            hours % 24,
            minutes % 60,
            seconds % 60
        )
    }

    fn keyboard(
        &self,
        page: i64,
        presentation: &BotPresentation,
        lang: Language,
    ) -> Vec<Vec<Button>> {
        let view = View::Unit;
        let uuid = self.unit.uuid;
        let mut keyboard = Vec::new();
        if self.creator {
            keyboard.push(vec![Decree::GetEnv.button(
                view,
                lang.text("Get environment", "Получить окружение"),
                Some(uuid),
            )]);
            for group in self.commands.chunks(2) {
                keyboard.push(
                    group
                        .iter()
                        .map(|command| {
                            Button::callback(
                                lang.device_command(*command),
                                Callback::Action.key(view, format!("{}_{uuid}", command.as_wire())),
                            )
                        })
                        .collect(),
                );
            }
        }
        let mut views = vec![Button::callback(
            lang.text("Unit IO", "Входы и выходы"),
            Callback::Unit.key(View::UnitIo, uuid.to_string()),
        )];
        if self.creator {
            views.push(Button::callback(
                lang.text("Unit logs", "Журнал аппарата"),
                Callback::Unit.key(View::UnitLog, uuid.to_string()),
            ));
        }
        keyboard.push(views);
        keyboard.push(detail_buttons(
            lang,
            view,
            uuid,
            page,
            Some(presentation.entity_url("unit", uuid)),
        ));
        keyboard
    }
}
