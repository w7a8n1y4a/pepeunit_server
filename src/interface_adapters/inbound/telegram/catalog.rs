use std::sync::Arc;

use anyhow::Context;
use chrono::NaiveDateTime;
use serde_json::Value;
use uuid::Uuid;

use super::{
    dispatch::{BotDocument, BotOutcome, BotPresentation, DocumentContent},
    transport::{BotReply, Button},
    views::{BotFilters, BotList, Callback, Decree, RepoType, View},
};
use crate::entities::{
    devices::topics::{Direction, Visibility},
    federation::{CollectionStatus, PeerTrust},
    identity::{Agent, UserRole},
    instances::CurrentInstance,
    notifications::NotificationKind,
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
    identity::{authorization::Authorization, telegram::TelegramSettings},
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
        settings: &TelegramSettings,
    ) -> Result<BotList, ApplicationError> {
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
                let mut keyboard = vec![filters.search_buttons(view, Some("My repos"))];
                keyboard.extend(filters.choices(
                    view,
                    RepoType::ALL.iter().map(AsRef::as_ref),
                    &filters.repository_types,
                ));
                if filters.repository_types.is_empty() {
                    return Ok(list("Repositories", 0, false, keyboard, String::new()));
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
                    "Repositories",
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
                let mut keyboard = vec![filters.search_buttons(view, Some("My units"))];
                keyboard.extend(filters.choices(
                    view,
                    Visibility::ALL.map(Visibility::as_wire),
                    &filters.visibility_levels,
                ));
                let has_items = !result.items.is_empty();
                keyboard.extend(result.items.into_iter().map(|row| {
                    let unit = row.unit;
                    item(
                        format!(
                            "{} · {}",
                            header(&unit.name),
                            unit.visibility_level.as_wire()
                        ),
                        unit.uuid,
                    )
                }));
                Ok(list(
                    "Units",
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
                            visibility: filters.visibility_levels.clone(),
                            order: SortOrder::Descending,
                        },
                        requested,
                        size,
                    )
                    .await?;
                let mut keyboard = vec![filters.search_buttons(view, None)];
                keyboard.extend(filters.choices(
                    view,
                    [Direction::Output.as_wire(), Direction::Input.as_wire()],
                    &filters.unit_types,
                ));
                keyboard.extend(filters.choices(
                    view,
                    Visibility::ALL.map(Visibility::as_wire),
                    &filters.visibility_levels,
                ));
                let has_items = !result.items.is_empty();
                keyboard.extend(result.items.into_iter().map(|io| {
                    item(
                        format!(
                            "{} · {} · {}",
                            header(&io.topic_name),
                            io.direction.as_wire(),
                            io.visibility_level.as_wire()
                        ),
                        io.uuid,
                    )
                }));
                Ok(list(
                    format!("Unit IO · {}", header(&unit.name)),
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
                            log.level.as_wire()
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                Ok(list(
                    format!("Unit logs · {}", header(&unit.name)),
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
                let mut keyboard = vec![filters.search_buttons(view, None)];
                let has_items = !result.items.is_empty();
                keyboard.extend(result.items.into_iter().map(|entry| {
                    let dashboard = entry.dashboard;
                    vec![Button::link(
                        header(&dashboard.name),
                        self.presentation.entity_url("dashboard", dashboard.uuid),
                    )]
                }));
                Ok(list(
                    "Dashboards",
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
                                peer.trust_status.as_wire(),
                                header(Self::origin_name(&peer.url))
                            ),
                            peer.uuid,
                        )
                    })
                    .collect();
                Ok(list(
                    "Peers",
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
                );
                let has_items = !result.items.is_empty();
                keyboard.extend(result.items.into_iter().map(|notice| {
                    let state = if notice.is_read { "" } else { "• " };
                    let label = if notice.small_text.is_empty() {
                        notice.kind.as_wire()
                    } else {
                        &notice.small_text
                    };
                    item(
                        BotReply::shorten(&format!("{state}{label}"), 64),
                        notice.uuid,
                    )
                }));
                Ok(list(
                    "Alerts",
                    result.total_count,
                    has_items,
                    keyboard,
                    String::new(),
                ))
            }
            View::Control => self.control(agent).await,
        }
    }

    async fn control(&self, agent: &Agent) -> Result<BotList, ApplicationError> {
        let user = Authorization(agent).user(UserRole::Admin)?;
        let view = View::Control;
        let mut buttons = Vec::new();
        if user.role == UserRole::Owner {
            buttons.push(vec![Decree::IntegrationTests.button(
                view,
                "Run API E2E tests",
                None,
            )]);
        }
        if ReadPeerScanAccess(self.store.clone())
            .execute(agent)
            .await?
        {
            buttons.push(vec![Decree::ScanAll.button(view, "Scan all peers", None)]);
        }
        buttons.push(vec![Decree::UpdateAllRepos.button(
            view,
            "Update all repositories",
            None,
        )]);
        buttons.push(vec![Decree::UpdateAllUnitsFirmware.button(
            view,
            "Update all unit firmware",
            None,
        )]);
        Ok(list(
            "Instance administration",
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
        settings: &TelegramSettings,
        log: bool,
    ) -> Result<BotOutcome, ApplicationError> {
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
                    row("Platform", repository.platform.as_wire()),
                    row(
                        "Sync status",
                        repository
                            .sync_status
                            .map_or("-", |status| status.as_wire()),
                    ),
                    row(
                        "Sync last time",
                        display_time(repository.sync_last_datetime),
                    ),
                    row(
                        "Sync error",
                        repository.sync_error.as_deref().unwrap_or("-"),
                    ),
                ];
                if let Some(credential) = &credentials {
                    rows.push(row("Credentials", credential.status.as_ref()));
                }
                let mut keyboard = Vec::new();
                if repository.is_public_repository
                    || credentials
                        .is_some_and(|credential| credential.status == CredentialStatus::Valid)
                {
                    keyboard.push(vec![Decree::LocalUpdate.button(
                        view,
                        "↻ Update local repository",
                        Some(uuid),
                    )]);
                }
                keyboard.push(detail_buttons(
                    view,
                    uuid,
                    page,
                    Some(self.presentation.entity_url("repo", uuid)),
                ));
                Ok(detail(
                    Self::repo_name(&repository.repository_url),
                    rows_table(&rows, "Repository"),
                    keyboard,
                    None,
                ))
            }
            View::UnitIo => {
                let io = ReadUnitIo(self.store.clone()).execute(agent, uuid).await?;
                let mut rows = vec![
                    row("Type", io.direction.as_wire()),
                    row("Visibility", io.visibility_level.as_wire()),
                    row("Last update", display_time(Some(io.last_update_datetime))),
                ];
                if io.direction == Direction::Input {
                    rows.push(row("Rewritable", display_bool(io.is_rewritable_input)));
                }
                if let Some(error) = io.last_message_error.filter(|message| !message.is_empty()) {
                    rows.push(row("Last error", error));
                }
                let mut body = rows_table(&rows, "Unit IO");
                if let Some(state) = io.state {
                    let state = serde_json::from_str::<Value>(&state)
                        .ok()
                        .and_then(|value| serde_json::to_string_pretty(&value).ok())
                        .unwrap_or(state);
                    body.push_str("\nState\n");
                    body.push_str(&state);
                }
                let keyboard = vec![detail_buttons(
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
                    row("Trust", peer.trust_status.as_wire()),
                    row(
                        "Collection",
                        peer.last_collection_status
                            .map_or("-", CollectionStatus::as_wire),
                    ),
                    row(
                        "Last ping (ms)",
                        peer.last_ping
                            .map_or("-".into(), |ping| format!("{:.0}", ping.round_ties_even())),
                    ),
                    row(
                        "Last success",
                        display_time(peer.last_success_datetime.map(|at| at.naive_utc())),
                    ),
                ];
                if let Some(error) = peer.last_collection_error.filter(|error| !error.is_empty()) {
                    rows.push(row("Error", error));
                }
                if let Some(state) = peer.state.and_then(|state| {
                    serde_json::from_value::<CurrentInstance>(Value::Object(state)).ok()
                }) {
                    rows.extend([
                        row("Version", state.version),
                        row("Units", state.metrics.unit_count),
                    ]);
                    if !state.contacts.email.is_empty() {
                        rows.push(row("Email", state.contacts.email));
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
                    keyboard.push(vec![Decree::Scan.button(view, "↻ Scan peer", Some(uuid))]);
                }
                keyboard.push(detail_buttons(view, uuid, page, None));
                Ok(detail(
                    Self::origin_name(&peer.url),
                    rows_table(&rows, "Peer"),
                    keyboard,
                    None,
                ))
            }
            View::Notification => self.alert(agent, uuid, page, settings, log).await,
            _ => Ok(BotOutcome::Expired),
        }
    }

    async fn alert(
        &self,
        agent: &Agent,
        uuid: Uuid,
        page: i64,
        settings: &TelegramSettings,
        log: bool,
    ) -> Result<BotOutcome, ApplicationError> {
        let notice = MarkNotificationRead(self.store.clone())
            .execute(agent, uuid)
            .await?;
        let view = View::Notification;
        if log {
            let Some(body) = notice.big_text.filter(|log| !log.is_empty()) else {
                return Ok(BotOutcome::Answer(
                    "This alert has no additional log.".into(),
                ));
            };
            let title = format!("Alert log · {}", notice.kind.as_wire());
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
                "← Back to alert",
                uuid,
                page,
            )]];
            return Ok(detail(title, body, keyboard, None));
        }
        let mut keyboard = Vec::new();
        if notice.big_text.as_ref().is_some_and(|log| !log.is_empty()) {
            keyboard.push(vec![
                Callback::Log.item_button(view, "Full log", uuid, page),
            ]);
        }
        keyboard.push(vec![Button::callback(
            "← Back",
            Callback::Back.key(view, ""),
        )]);
        Ok(BotOutcome::Detail {
            reply: BotReply {
                title: format!("Alert · {}", notice.kind.as_wire()),
                body: notice.table_text,
                keyboard,
                body_limit: Some(settings.alert_text_limit),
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
    view: View,
    uuid: Uuid,
    page: i64,
    url: Option<String>,
) -> Vec<Button> {
    let mut buttons = vec![
        Button::callback("← Back", Callback::Back.key(view, "")),
        Callback::Item.item_button(view, "↻ Refresh", uuid, page),
    ];
    if let Some(url) = url {
        buttons.push(Button::link("Browser", url));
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

pub(super) fn display_bytes(mut bytes: f64) -> String {
    for unit in ["B", "KB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB"] {
        if bytes < 1000.0 {
            return format!("{bytes:.2} {unit}");
        }
        bytes /= 1024.0;
    }
    format!("{bytes:.2} YB")
}

pub(super) fn display_bool(value: bool) -> &'static str {
    if value { "True" } else { "False" }
}

pub(super) fn rows_table(rows: &[[String; 2]], title: &str) -> String {
    MonospaceTable::render(rows, title, [Some(15), Some(38)])
}
