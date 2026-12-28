use std::sync::Arc;

use anyhow::Context;
use chrono::NaiveDateTime;
use serde_json::Value;
use uuid::Uuid;

use super::{
    dispatch::{BotDocument, BotOutcome, BotPresentation, DocumentContent},
    transport::{BotDisplay, BotReply, Button},
    views::{BotFilters, BotList, Callback, Decree, RepoType, View},
};
use crate::entities::{
    devices::topics::{Direction, Visibility},
    federation::PeerTrust,
    identity::{Agent, UserRole},
    instances::CurrentInstance,
    language::Language,
    notifications::NotificationKind,
    operations::OperationKind,
    repositories::{CredentialStatus, RepositoryAddress},
    telemetry::logs::LogLevel,
};
use crate::interface_adapters::inbound::presentation::table::MonospaceTable;
use crate::use_cases::{
    dashboards::{DashboardFilter, DashboardStore, management::ListDashboards},
    devices::{
        unit::{ReadUnit, UnitCatalog, UnitOwners},
        unit_io::{ListUnitIos, ReadUnitIo, UnitIoFilter, UnitIoStore},
        unit_list::{IncludedIo, ListUnits, UnitListFilter, UnitListStore},
        unit_logs::{ListUnitLogs, UnitLogFilter, UnitLogHistory, UnitLogTopics},
    },
    errors::ApplicationError,
    federation::{
        PeerStore, ReadPeers,
        collection::FederationRuntime,
        management::{PeerManagement, ReadPeer, ReadPeerScanAccess},
    },
    identity::authorization::Authorization,
    notifications::{
        ListNotifications, MarkNotificationRead, NotificationFilter, NotificationInbox,
    },
    pagination::SortOrder,
    repositories::{
        ListRepositoryRows, ReadRepository, ReadRepositoryCredentials, RepositoryCatalog,
        RepositoryCredentialVault, RepositoryFilter,
    },
};

pub struct BotCatalog<R, V, H> {
    pub store: R,
    pub vault: V,
    pub history: H,
    pub reserved_inputs: Arc<[String]>,
    pub presentation: Arc<BotPresentation>,
}

impl<R, V, H> BotCatalog<R, V, H>
where
    R: Clone
        + RepositoryCatalog
        + UnitCatalog
        + UnitOwners
        + UnitListStore
        + UnitIoStore
        + UnitLogTopics
        + DashboardStore
        + PeerStore
        + PeerManagement
        + FederationRuntime
        + NotificationInbox,
    V: Clone + RepositoryCredentialVault,
    H: Clone + UnitLogHistory,
{
    pub async fn list(
        &self,
        agent: &Agent,
        view: View,
        filters: &BotFilters,
        display: BotDisplay<'_>,
    ) -> Result<BotList, ApplicationError> {
        let BotDisplay {
            settings,
            language: lang,
        } = display;
        let size = settings.items_per_page;
        let requested = filters.requested(size);
        let search = filters.search_string.clone().unwrap_or_default();
        let creator = match agent {
            Agent::User(user) if filters.is_only_my_entity => Some(user.uuid),
            _ => None,
        };
        let header = |name: &str| {
            name.chars()
                .take(settings.entity_header_chars)
                .collect::<String>()
        };
        let item = |label: String, uuid: Uuid| {
            vec![Callback::Item.item_button(view, label, uuid, filters.page)]
        };
        match view {
            View::Repo => {
                let mut keyboard = vec![filters.search_buttons(
                    view,
                    Some(lang.text("My repos", "Мои репозитории")),
                    lang,
                )];
                keyboard.extend(filters.choices(
                    view,
                    RepoType::ALL.iter().map(AsRef::as_ref),
                    &filters.repository_types,
                    lang,
                ));
                if filters.repository_types.is_empty() {
                    return Ok(list(
                        lang.text("Repositories", "Репозитории"),
                        0,
                        false,
                        keyboard,
                        String::new(),
                    ));
                }
                let result = ListRepositoryRows::execute(
                    &self.store,
                    agent,
                    RepositoryFilter {
                        uuids: Vec::new(),
                        creator_uuid: creator,
                        public: filters.public_only(),
                        has_manifest: None,
                        search,
                        creation: SortOrder::Descending,
                        update: SortOrder::Descending,
                        url: None,
                        child_unit_count: None,
                    },
                    requested,
                    size,
                )
                .await?;
                let has_items = !result.items.is_empty();
                keyboard.extend(result.items.into_iter().map(|row| {
                    let repository = row.repository;
                    let name = header(&Self::repo_name(&repository.repository_url));
                    item(
                        format!("{} · {name}", repository.platform.as_wire()),
                        repository.uuid,
                    )
                }));
                Ok(list(
                    lang.text("Repositories", "Репозитории"),
                    result.total_count,
                    has_items,
                    keyboard,
                    String::new(),
                ))
            }
            View::Unit => {
                let units = ListUnits {
                    units: self.store.clone(),
                    reserved_inputs: self.reserved_inputs.clone(),
                };
                let result = units
                    .execute(
                        agent,
                        UnitListFilter {
                            uuids: Vec::new(),
                            creator,
                            dashboard_shared: false,
                            repo: None,
                            auto_update: None,
                            status: None,
                            visibility: filters.visibility_levels.clone(),
                            search,
                            create_order: SortOrder::Descending,
                            update_order: SortOrder::Descending,
                            name_order: SortOrder::Ascending,
                            included_io: IncludedIo::Omit,
                        },
                        requested,
                        size,
                    )
                    .await?;
                let mut keyboard = vec![filters.search_buttons(
                    view,
                    Some(lang.text("My units", "Мои аппараты")),
                    lang,
                )];
                keyboard.extend(filters.choices(
                    view,
                    Visibility::ALL.map(Visibility::as_wire),
                    &filters.visibility_levels,
                    lang,
                ));
                let has_items = !result.items.is_empty();
                keyboard.extend(result.items.into_iter().map(|row| {
                    let unit = row.unit;
                    item(
                        format!(
                            "{} · {}",
                            header(&unit.name),
                            lang.visibility(unit.visibility_level)
                        ),
                        unit.uuid,
                    )
                }));
                Ok(list(
                    lang.text("Units", "Аппараты"),
                    result.total_count,
                    has_items,
                    keyboard,
                    String::new(),
                ))
            }
            View::UnitIo => {
                let parent = filters
                    .unit_uuid
                    .context("UnitIO view has no parent Unit")?;
                let unit = ReadUnit(self.store.clone()).execute(agent, parent).await?;
                let io = ListUnitIos {
                    units: self.store.clone(),
                    reserved_inputs: self.reserved_inputs.clone(),
                };
                let result = io
                    .execute(
                        agent,
                        UnitIoFilter {
                            uuids: Vec::new(),
                            unit_uuid: Some(unit.uuid),
                            output_uuid: None,
                            dashboard_source: false,
                            search,
                            directions: filters.unit_types.clone(),
                            order: SortOrder::Descending,
                        },
                        requested,
                        size,
                    )
                    .await?;
                let mut keyboard = vec![filters.search_buttons(view, None, lang)];
                keyboard.extend(filters.choices(
                    view,
                    [Direction::Output.as_wire(), Direction::Input.as_wire()],
                    &filters.unit_types,
                    lang,
                ));
                let has_items = !result.items.is_empty();
                keyboard.extend(result.items.into_iter().map(|io| {
                    item(
                        format!(
                            "{} · {}",
                            header(&io.topic_name),
                            lang.direction(io.direction)
                        ),
                        io.uuid,
                    )
                }));
                Ok(list(
                    format!(
                        "{} · {}",
                        lang.text("Unit IO", "Входы и выходы"),
                        header(&unit.name)
                    ),
                    result.total_count,
                    has_items,
                    keyboard,
                    String::new(),
                ))
            }
            View::UnitLog => {
                let parent = filters.unit_uuid.context("Log view has no parent Unit")?;
                let unit = ReadUnit(self.store.clone()).execute(agent, parent).await?;
                let logs = ListUnitLogs {
                    units: self.store.clone(),
                    history: self.history.clone(),
                };
                let result = logs
                    .execute(
                        agent,
                        UnitLogFilter {
                            uuid: unit.uuid,
                            levels: filters.log_levels.clone(),
                            order: SortOrder::Descending,
                        },
                        requested,
                        size,
                    )
                    .await?;
                let keyboard = filters.choices(
                    view,
                    LogLevel::ALL.map(LogLevel::as_wire),
                    &filters.log_levels,
                    lang,
                );
                let body = result
                    .items
                    .iter()
                    .rev()
                    .map(|log| {
                        let excerpt =
                            BotReply::shorten(&log.text.lines().collect::<Vec<_>>().join(" "), 120);
                        format!(
                            "{} {} {excerpt}",
                            log.at.format("%Y-%m-%d %H:%M:%S"),
                            lang.log_level(log.level)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                Ok(list(
                    format!(
                        "{} · {}",
                        lang.text("Unit logs", "Журнал аппарата"),
                        header(&unit.name)
                    ),
                    result.total_count,
                    !result.items.is_empty(),
                    keyboard,
                    body,
                ))
            }
            View::Dashboard => {
                let result = ListDashboards(self.store.clone())
                    .execute(
                        agent,
                        DashboardFilter {
                            search,
                            order: SortOrder::Descending,
                        },
                        requested,
                        size,
                    )
                    .await?;
                let mut keyboard = vec![filters.search_buttons(view, None, lang)];
                let has_items = !result.items.is_empty();
                keyboard.extend(result.items.into_iter().map(|entry| {
                    let dashboard = entry.dashboard;
                    vec![Button::link(
                        header(&dashboard.name),
                        self.presentation.entity_url("dashboard", dashboard.uuid),
                    )]
                }));
                Ok(list(
                    lang.text("Dashboards", "Панели"),
                    result.total_count,
                    has_items,
                    keyboard,
                    String::new(),
                ))
            }
            View::Peer => {
                let trust = PeerTrust::ALL.map(|trust| trust.as_wire().to_owned());
                let result = ReadPeers(self.store.clone())
                    .execute(agent, &trust, requested, size)
                    .await?;
                let keyboard = result
                    .items
                    .iter()
                    .map(|peer| {
                        item(
                            format!(
                                "{} · {}",
                                lang.peer_trust(peer.trust_status),
                                header(Self::origin_name(&peer.url))
                            ),
                            peer.uuid,
                        )
                    })
                    .collect();
                Ok(list(
                    lang.text("Peers", "Инстансы"),
                    result.total_count,
                    !result.items.is_empty(),
                    keyboard,
                    String::new(),
                ))
            }
            View::Notification => {
                let result = ListNotifications(self.store.clone())
                    .execute(
                        agent,
                        NotificationFilter {
                            kinds: filters.notification_types.clone(),
                            is_read: None,
                        },
                        requested,
                        size,
                    )
                    .await?;
                let mut keyboard = filters.choices(
                    view,
                    NotificationKind::wire_names(),
                    &filters.notification_types,
                    lang,
                );
                let has_items = !result.items.is_empty();
                keyboard.extend(result.items.into_iter().map(|notice| {
                    let state = if notice.is_read { "" } else { "• " };
                    let label = if notice.small_text.is_empty() {
                        lang.notice_name(notice.kind)
                    } else {
                        &notice.small_text
                    };
                    item(
                        BotReply::shorten(&format!("{state}{label}"), 64),
                        notice.uuid,
                    )
                }));
                Ok(list(
                    lang.text("Alerts", "Уведомления"),
                    result.total_count,
                    has_items,
                    keyboard,
                    String::new(),
                ))
            }
            View::Control => self.control(agent, lang).await,
        }
    }

    async fn control(&self, agent: &Agent, lang: Language) -> Result<BotList, ApplicationError> {
        let user = Authorization(agent).user(UserRole::Admin)?;
        let view = View::Control;
        let mut buttons = Vec::new();
        if user.role == UserRole::Owner {
            buttons.push(vec![Decree::IntegrationTests.button(
                view,
                lang.text("Run API E2E tests", "Запустить тесты API E2E"),
                None,
            )]);
        }
        if ReadPeerScanAccess(self.store.clone())
            .execute(agent)
            .await?
        {
            buttons.push(vec![Decree::ScanAll.button(
                view,
                lang.text("Scan all peers", "Опросить все инстансы"),
                None,
            )]);
        }
        buttons.push(vec![Decree::UpdateAllRepos.button(
            view,
            lang.text("Update all repositories", "Обновить все репозитории"),
            None,
        )]);
        buttons.push(vec![Decree::UpdateAllUnitsFirmware.button(
            view,
            lang.text(
                "Update all unit firmware",
                "Обновить прошивки всех аппаратов",
            ),
            None,
        )]);
        Ok(list(
            lang.text("Instance administration", "Управление инстансом"),
            0,
            false,
            buttons,
            String::new(),
        ))
    }

    pub async fn detail(
        &self,
        agent: &Agent,
        view: View,
        uuid: Uuid,
        page: i64,
        display: BotDisplay<'_>,
        log: bool,
    ) -> Result<BotOutcome, ApplicationError> {
        let BotDisplay {
            settings,
            language: lang,
        } = display;
        if log && view != View::Notification {
            return Ok(BotOutcome::Expired);
        }
        match view {
            View::Repo => {
                let repository = ReadRepository(self.store.clone())
                    .execute(agent, uuid)
                    .await?
                    .repository;
                let credentials = if repository.is_public_repository {
                    None
                } else {
                    ReadRepositoryCredentials {
                        catalog: self.store.clone(),
                        credentials: self.vault.clone(),
                    }
                    .execute(agent, uuid)
                    .await?
                };
                let mut rows = vec![
                    row(
                        lang.text("Platform", "Платформа"),
                        repository.platform.as_wire(),
                    ),
                    row(
                        lang.text("Sync status", "Синхронизация"),
                        repository
                            .sync_status
                            .map_or("-", |status| lang.repo_status(status)),
                    ),
                    row(
                        lang.text("Sync last time", "Время синхр."),
                        display_time(repository.sync_last_datetime),
                    ),
                    row(
                        lang.text("Sync error", "Ошибка синхр."),
                        lang.diagnostic(repository.sync_error.as_deref().unwrap_or("-")),
                    ),
                ];
                if let Some(credential) = &credentials {
                    rows.push(row(
                        lang.text("Credentials", "Учётные данные"),
                        lang.credentials(credential.status),
                    ));
                }
                let mut keyboard = Vec::new();
                if repository.is_public_repository
                    || credentials
                        .is_some_and(|credential| credential.status == CredentialStatus::Valid)
                {
                    keyboard.push(vec![Decree::LocalUpdate.button(
                        view,
                        lang.text(
                            "↻ Update local repository",
                            "↻ Обновить локальный репозиторий",
                        ),
                        Some(uuid),
                    )]);
                }
                keyboard.push(detail_buttons(
                    lang,
                    view,
                    uuid,
                    page,
                    Some(self.presentation.entity_url("repo", uuid)),
                ));
                Ok(detail(
                    Self::repo_name(&repository.repository_url),
                    rows_table(&rows, lang.text("Repository", "Репозиторий")),
                    keyboard,
                    None,
                ))
            }
            View::UnitIo => {
                let io = ReadUnitIo(self.store.clone()).summary(agent, uuid).await?;
                let mut rows = vec![row(lang.text("Type", "Тип"), lang.direction(io.direction))];
                let owner = matches!(agent,Agent::User(user) if user.uuid==io.creator_uuid);
                if owner {
                    rows.push(row(
                        lang.text("Last update", "Обновление"),
                        display_time(Some(io.last_update_datetime)),
                    ));
                }
                if owner && io.direction == Direction::Input {
                    rows.push(row(
                        lang.text("Rewritable", "Перезапись"),
                        display_bool(lang, io.is_rewritable_input),
                    ));
                }
                if owner
                    && let Some(error) = io.last_message_error.filter(|message| !message.is_empty())
                {
                    rows.push(row(
                        lang.text("Last error", "Посл. ошибка"),
                        lang.diagnostic(&error),
                    ));
                }
                let mut body = rows_table(&rows, lang.text("Unit IO", "Входы и выходы"));
                if owner && let Some(state) = io.state {
                    let state = serde_json::from_str::<Value>(&state)
                        .ok()
                        .and_then(|value| serde_json::to_string_pretty(&value).ok())
                        .unwrap_or(state);
                    body.push_str(lang.text("\nState\n", "\nСостояние\n"));
                    body.push_str(&state);
                }
                let keyboard = vec![detail_buttons(
                    lang,
                    view,
                    uuid,
                    page,
                    Some(self.presentation.entity_url("unit-node", uuid)),
                )];
                let title: String = io
                    .topic_name
                    .chars()
                    .take(settings.entity_header_chars)
                    .collect();
                Ok(detail(title, body, keyboard, Some(io.unit_uuid)))
            }
            View::Peer => {
                let peer = ReadPeer(self.store.clone()).execute(agent, uuid).await?;
                let mut rows = vec![
                    row(
                        lang.text("Trust", "Доверие"),
                        lang.peer_trust(peer.trust_status),
                    ),
                    row(
                        lang.text("Collection", "Опрос"),
                        peer.last_collection_status
                            .map_or("-", |value| lang.collection_status(value)),
                    ),
                    row(
                        lang.text("Last ping (ms)", "Отклик (мс)"),
                        peer.last_ping
                            .map_or("-".into(), |ping| format!("{:.0}", ping.round_ties_even())),
                    ),
                    row(
                        lang.text("Last success", "Успешный опрос"),
                        display_time(peer.last_success_datetime.map(|at| at.naive_utc())),
                    ),
                ];
                if let Some(error) = peer.last_collection_error.filter(|error| !error.is_empty()) {
                    rows.push(row(lang.text("Error", "Ошибка"), lang.diagnostic(&error)));
                }
                if let Some(state) = peer.state.and_then(|state| {
                    serde_json::from_value::<CurrentInstance>(Value::Object(state)).ok()
                }) {
                    rows.extend([
                        row(lang.text("Version", "Версия"), state.version),
                        row(lang.text("Units", "Аппараты"), state.metrics.unit_count),
                    ]);
                    if !state.contacts.email.is_empty() {
                        rows.push(row(lang.text("Email", "Эл. почта"), state.contacts.email));
                    }
                    if !state.contacts.telegram.is_empty() {
                        rows.push(row("Telegram", state.contacts.telegram));
                    }
                }
                let mut keyboard = Vec::new();
                if ReadPeerScanAccess(self.store.clone())
                    .execute(agent)
                    .await?
                {
                    keyboard.push(vec![Decree::Scan.button(
                        view,
                        lang.text("↻ Scan peer", "↻ Опросить инстанс"),
                        Some(uuid),
                    )]);
                }
                keyboard.push(detail_buttons(lang, view, uuid, page, None));
                Ok(detail(
                    Self::origin_name(&peer.url),
                    rows_table(&rows, lang.text("Peer", "Инстанс")),
                    keyboard,
                    None,
                ))
            }
            View::Notification => self.alert(agent, uuid, page, display, log).await,
            _ => Ok(BotOutcome::Expired),
        }
    }

    async fn alert(
        &self,
        agent: &Agent,
        uuid: Uuid,
        page: i64,
        display: BotDisplay<'_>,
        log: bool,
    ) -> Result<BotOutcome, ApplicationError> {
        let BotDisplay {
            settings,
            language: lang,
        } = display;
        let notice = MarkNotificationRead(self.store.clone())
            .execute(agent, uuid)
            .await?;
        let view = View::Notification;
        if log {
            let Some(body) = notice.big_text.filter(|log| !log.is_empty()) else {
                return Ok(BotOutcome::Answer(
                    lang.text(
                        "This alert has no additional log.",
                        "У этого уведомления нет дополнительного журнала.",
                    )
                    .into(),
                ));
            };
            let title = format!(
                "{} · {}",
                lang.text("Alert log", "Журнал уведомления"),
                lang.notice_name(notice.kind)
            );
            let max_body = BotReply::body_budget(&title);
            if body.encode_utf16().count() > max_body.min(settings.alert_text_limit) {
                return Ok(BotOutcome::Document(BotDocument {
                    filename: "alert.log".into(),
                    content: DocumentContent::Text(body),
                    caption: None,
                }));
            }
            let keyboard = vec![vec![Callback::Item.item_button(
                view,
                lang.text("← Back to alert", "← К уведомлению"),
                uuid,
                page,
            )]];
            return Ok(detail(title, body, keyboard, None));
        }
        let mut keyboard = Vec::new();
        if notice.big_text.as_ref().is_some_and(|log| !log.is_empty()) {
            keyboard.push(vec![Callback::Log.item_button(
                view,
                lang.text("Full log", "Полный журнал"),
                uuid,
                page,
            )]);
        }
        keyboard.push(vec![Button::callback(
            lang.text("← Back", "← Назад"),
            Callback::Back.key(view, ""),
        )]);
        Ok(BotOutcome::Detail {
            reply: BotReply {
                title: format!(
                    "{} · {}",
                    lang.text("Alert", "Уведомление"),
                    lang.notice_name(notice.kind)
                ),
                body: notice.table_text,
                keyboard,
                body_limit: match notice.kind {
                    NotificationKind::Operation(OperationKind::ExportAccount) => None,
                    _ => Some(settings.alert_text_limit),
                },
            },
            parent: None,
        })
    }
}

impl<R, V, H> BotCatalog<R, V, H> {
    fn origin_name(url: &str) -> &str {
        let tail = url.split_once("://").map_or(url, |(_, path)| path);
        tail.split('/').next().unwrap_or_default()
    }

    fn repo_name(url: &str) -> String {
        let clean = RepositoryAddress::published(url.to_owned()).unwrap_or_default();
        let name = clean
            .split_once("://")
            .map_or(clean.as_str(), |(_, name)| name)
            .trim_end_matches('/');
        name.strip_suffix(".git").unwrap_or(name).to_owned()
    }
}

impl BotPresentation {
    pub fn entity_url(&self, path: &str, entity: Uuid) -> String {
        format!("{}/{path}/{entity}", self.frontend.trim_end_matches('/'))
    }
}

pub(super) fn detail(
    title: impl Into<String>,
    body: String,
    keyboard: Vec<Vec<Button>>,
    parent: Option<Uuid>,
) -> BotOutcome {
    BotOutcome::Detail {
        reply: BotReply {
            title: title.into(),
            body,
            keyboard,
            body_limit: None,
        },
        parent,
    }
}

pub(super) fn detail_buttons(
    lang: Language,
    view: View,
    uuid: Uuid,
    page: i64,
    url: Option<String>,
) -> Vec<Button> {
    let mut buttons = vec![
        Button::callback(lang.text("← Back", "← Назад"), Callback::Back.key(view, "")),
        Callback::Item.item_button(view, lang.text("↻ Refresh", "↻ Обновить"), uuid, page),
    ];
    if let Some(url) = url {
        buttons.push(Button::link(lang.text("Browser", "В браузере"), url));
    }
    buttons
}

fn list(
    title: impl Into<String>,
    count: i64,
    has_items: bool,
    keyboard: Vec<Vec<Button>>,
    body: String,
) -> BotList {
    BotList {
        count,
        has_items,
        reply: BotReply {
            title: title.into(),
            keyboard,
            body,
            body_limit: None,
        },
    }
}

pub(super) fn row(label: &str, value: impl ToString) -> [String; 2] {
    [label.into(), value.to_string()]
}

pub(super) fn display_time(time: Option<NaiveDateTime>) -> String {
    time.map_or_else(
        || "-".into(),
        |time| time.format("%Y-%m-%d %H:%M:%S").to_string(),
    )
}

pub(super) fn display_bytes(lang: Language, mut bytes: f64) -> String {
    let units = match lang {
        Language::En => ["B", "KB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB"],
        Language::Ru => ["Б", "КБ", "МБ", "ГБ", "ТБ", "ПБ", "ЭБ", "ЗБ", "ЙБ"],
    };
    for unit in units {
        if bytes < 1000.0 {
            return format!("{bytes:.2} {unit}");
        }
        bytes /= 1024.0;
    }
    format!("{bytes:.2} {}", lang.text("YB", "ЙБ"))
}

pub(super) fn display_bool(lang: Language, value: bool) -> &'static str {
    if value {
        lang.text("True", "Да")
    } else {
        lang.text("False", "Нет")
    }
}

pub(super) fn rows_table(rows: &[[String; 2]], title: &str) -> String {
    MonospaceTable::render(rows, title, [Some(15), Some(38)])
}
