use std::future::Future;

use anyhow::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::protocol::{BotChat, TelegramCommand};
use super::transport::{BotReply, Button};
use crate::entities::{
    devices::topics::{Direction, Visibility},
    language::Language,
    notifications::NotificationKind,
    telemetry::logs::LogLevel,
};
use crate::use_cases::pagination::PageRequest;

#[derive(Clone, Copy, PartialEq, Eq, strum::AsRefStr, strum::EnumString)]
pub enum View {
    Repo,
    Unit,
    #[strum(serialize = "UnitIO")]
    UnitIo,
    UnitLog,
    Dashboard,
    Peer,
    Notification,
    Control,
}

impl View {
    pub fn command(command: TelegramCommand) -> Option<Self> {
        match command {
            TelegramCommand::Repo => Some(Self::Repo),
            TelegramCommand::Unit => Some(Self::Unit),
            TelegramCommand::Peers => Some(Self::Peer),
            TelegramCommand::Dashboard => Some(Self::Dashboard),
            TelegramCommand::Alerts => Some(Self::Notification),
            TelegramCommand::Control => Some(Self::Control),
            _ => None,
        }
    }

    pub fn opens_directly(self) -> bool {
        !matches!(self, Self::UnitIo | Self::UnitLog)
    }

    pub fn search_state(self) -> Option<&'static str> {
        match self {
            Self::Dashboard => Some("DashboardStates:waiting_for_search"),
            Self::Repo => Some("RepoStates:waiting_for_search"),
            Self::Unit => Some("UnitStates:waiting_for_search"),
            Self::UnitIo => Some("UnitIOStates:waiting_for_search"),
            _ => None,
        }
    }

    pub fn from_search_state(state: &str) -> Option<Self> {
        [Self::Dashboard, Self::Repo, Self::Unit, Self::UnitIo]
            .into_iter()
            .find(|view| view.search_state() == Some(state))
    }
}

#[derive(Clone, Copy, strum::AsRefStr, strum::EnumString)]
#[strum(serialize_all = "snake_case")]
pub enum Callback {
    PrevPage,
    NextPage,
    Back,
    Search,
    ClearSearch,
    Toggle,
    #[strum(serialize = "uuid")]
    Item,
    #[strum(serialize = "decres")]
    Action,
    Unit,
    Log,
}

#[derive(Clone, Copy, strum::AsRefStr, strum::EnumString)]
pub enum Decree {
    LocalUpdate,
    Scan,
    ScanAll,
    IntegrationTests,
    UpdateAllRepos,
    UpdateAllUnitsFirmware,
    GetEnv,
}

impl Decree {
    pub fn button(self, view: View, text: impl Into<String>, subject: Option<Uuid>) -> Button {
        let action = self.as_ref();
        let data = subject.map_or_else(
            || action.to_owned(),
            |subject| format!("{action}_{subject}"),
        );
        Button::callback(text, Callback::Action.key(view, data))
    }
}

impl Callback {
    pub const NOOP: &str = "noop";

    pub fn parse(data: &str) -> Option<(View, Self, &str)> {
        let (view, tail) = data.split_once('_')?;
        let view = view.parse().ok()?;
        if let Ok(action) = tail.parse() {
            return Some((view, action, ""));
        }
        let (action, params) = tail.split_once('_')?;
        Some((view, action.parse().ok()?, params))
    }

    pub fn key(self, view: View, params: impl AsRef<str>) -> String {
        let view = view.as_ref();
        let action = self.as_ref();
        let params = params.as_ref();
        if params.is_empty() {
            format!("{view}_{action}")
        } else {
            format!("{view}_{action}_{params}")
        }
    }

    pub fn item_data(params: &str) -> Option<(Uuid, i64)> {
        let (uuid, page) = params.rsplit_once('_')?;
        Some((
            Uuid::try_parse(uuid).ok()?,
            page.parse::<i64>().ok()?.max(1),
        ))
    }

    pub fn item_button(
        self,
        view: View,
        label: impl Into<String>,
        uuid: Uuid,
        page: i64,
    ) -> Button {
        Button::callback(label, self.key(view, format!("{uuid}_{page}")))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(default)]
pub struct BotFilters {
    pub page: i64,
    pub visibility_levels: Vec<String>,
    pub unit_types: Vec<String>,
    pub log_levels: Vec<String>,
    pub repository_types: Vec<String>,
    pub notification_types: Vec<String>,
    pub is_only_my_entity: bool,
    pub search_string: Option<String>,
    pub unit_uuid: Option<Uuid>,
}

#[derive(Clone, Copy, strum::AsRefStr, strum::EnumString)]
pub enum RepoType {
    Private,
    Public,
}

impl RepoType {
    pub const ALL: [Self; 2] = [Self::Private, Self::Public];
}

impl Default for BotFilters {
    fn default() -> Self {
        Self {
            page: 1,
            visibility_levels: Visibility::ALL
                .map(|level| level.as_wire().to_owned())
                .into(),
            unit_types: Direction::ALL
                .map(|direction| direction.as_wire().to_owned())
                .into(),
            log_levels: LogLevel::ALL.map(|level| level.as_wire().to_owned()).into(),
            repository_types: RepoType::ALL.map(|kind| kind.as_ref().to_owned()).into(),
            notification_types: NotificationKind::wire_names().map(str::to_owned).collect(),
            is_only_my_entity: false,
            search_string: None,
            unit_uuid: None,
        }
    }
}

impl BotFilters {
    const MINE: &str = "mine";
    const FILTER_BUTTONS_PER_ROW: usize = 3;

    pub fn requested(&self, page_size: i32) -> PageRequest {
        let offset = self
            .page
            .saturating_sub(1)
            .max(0)
            .saturating_mul(i64::from(page_size));
        PageRequest {
            offset: Some(offset.into()),
            limit: Some(page_size.into()),
        }
    }

    pub fn public_only(&self) -> Option<bool> {
        match self.repository_types.as_slice() {
            [kind] => Some(kind == RepoType::Public.as_ref()),
            _ => None,
        }
    }

    pub fn toggle(&mut self, view: View, target: &str) -> bool {
        if target == Self::MINE {
            self.is_only_my_entity = !self.is_only_my_entity;
            return true;
        }
        let selected = if view == View::Repo {
            if target.parse::<RepoType>().is_err() {
                return false;
            }
            &mut self.repository_types
        } else if Visibility::from_wire(target).is_some() {
            &mut self.visibility_levels
        } else if Direction::from_wire(target).is_some() {
            &mut self.unit_types
        } else if LogLevel::ALL.iter().any(|level| level.as_wire() == target) {
            &mut self.log_levels
        } else if NotificationKind::from_wire(target).is_some() {
            &mut self.notification_types
        } else {
            return false;
        };
        if let Some(index) = selected.iter().position(|value| value == target) {
            selected.remove(index);
        } else {
            selected.push(target.into());
        }
        true
    }

    pub fn search_buttons(&self, view: View, owned: Option<&str>, lang: Language) -> Vec<Button> {
        let mut buttons = vec![Button::callback(
            lang.text("🔍 Search", "🔍 Поиск"),
            Callback::Search.key(view, ""),
        )];
        if self.search_string.is_some() {
            buttons.push(Button::callback(
                lang.text("Clear search", "Очистить поиск"),
                Callback::ClearSearch.key(view, ""),
            ));
        }
        if let Some(label) = owned {
            buttons.push(Button::callback(
                format!("{} {label}", Self::indicator(self.is_only_my_entity)),
                Callback::Toggle.key(view, Self::MINE),
            ));
        }
        buttons
    }

    pub fn choices<'a>(
        &self,
        view: View,
        choices: impl IntoIterator<Item = &'a str>,
        selected: &[String],
        lang: Language,
    ) -> Vec<Vec<Button>> {
        let mut buttons = choices.into_iter().map(|choice| {
            let selected = selected.iter().any(|name| name == choice);
            let label = match view {
                View::Unit | View::Repo => {
                    Visibility::from_wire(choice).map(|value| lang.visibility(value))
                }
                View::UnitIo => Direction::from_wire(choice).map(|value| lang.direction(value)),
                View::UnitLog => LogLevel::from_wire(choice).map(|value| lang.log_level(value)),
                View::Notification => {
                    NotificationKind::from_wire(choice).map(|value| lang.notice_name(value))
                }
                _ => None,
            }
            .unwrap_or(choice);
            Button::callback(
                format!("{} {label}", Self::indicator(selected)),
                Callback::Toggle.key(view, choice),
            )
        });
        let per_row = match view {
            View::Notification => 1,
            View::UnitLog => 2,
            _ => Self::FILTER_BUTTONS_PER_ROW,
        };
        let mut rows = Vec::new();
        loop {
            let row: Vec<_> = buttons.by_ref().take(per_row).collect();
            if row.is_empty() {
                return rows;
            }
            rows.push(row);
        }
    }

    fn indicator(active: bool) -> &'static str {
        if active { "🟢" } else { "🔴" }
    }
}

pub struct BotList {
    pub count: i64,
    pub has_items: bool,
    pub reply: BotReply,
}

impl BotList {
    pub fn decorate(&mut self, view: View, filters: &BotFilters, total_pages: i64, lang: Language) {
        if let Some(search) = &filters.search_string {
            self.reply.title.push_str(" · ");
            self.reply.title.push_str(search);
        }
        if !self.has_items {
            self.reply.keyboard.push(vec![Button::callback(
                lang.text("No results", "Ничего не найдено"),
                Callback::NOOP,
            )]);
        }
        if total_pages > 1 {
            let page = filters.page;
            let mut buttons = Vec::new();
            if page > 1 {
                buttons.push(Button::callback("⬅️", Callback::PrevPage.key(view, "")));
            }
            buttons.push(Button::callback(
                format!("{page}/{total_pages}"),
                Callback::NOOP,
            ));
            if page < total_pages {
                buttons.push(Button::callback("➡️", Callback::NextPage.key(view, "")));
            }
            self.reply.keyboard.push(buttons);
        }
        if let Some(unit) = filters.unit_uuid {
            self.reply.keyboard.push(vec![Callback::Item.item_button(
                View::Unit,
                lang.text("← Back to unit", "← К аппарату"),
                unit,
                1,
            )]);
        }
    }
}

#[derive(Clone, Copy)]
pub enum BotStateKey {
    SearchState,
    SearchData,
    Menu,
    View(View, i64),
}

pub trait BotState: Send + Sync {
    fn load(
        &self,
        chat: BotChat,
        key: BotStateKey,
    ) -> impl Future<Output = Result<Option<String>>> + Send;
    fn store(
        &self,
        chat: BotChat,
        key: BotStateKey,
        value: String,
    ) -> impl Future<Output = Result<()>> + Send;
    fn start_search(
        &self,
        chat: BotChat,
        state: &str,
        message: i64,
    ) -> impl Future<Output = Result<()>> + Send;
    fn clear_search(&self, chat: BotChat) -> impl Future<Output = Result<()>> + Send;
}
