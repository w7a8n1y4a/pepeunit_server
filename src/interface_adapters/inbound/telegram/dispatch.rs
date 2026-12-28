use std::{future::Future, sync::Arc, time::Instant};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Mutex, OnceCell};
use uuid::Uuid;

use super::{
    protocol::{
        BotCommand, BotIdentity, TelegramCommand, TelegramDispatcher, TelegramTransport,
        TelegramUpdate, TelegramUser,
    },
    transport::{BotDisplay, BotReply, Button, Respond},
    views::{BotFilters, BotList, BotState, BotStateKey, Callback, View},
};
use crate::entities::{
    identity::Agent, instances::PublicMetrics, language::Language, shared::error_code::ErrorCode,
};
use crate::interface_adapters::inbound::presentation::table::MonospaceTable;
use crate::use_cases::{
    errors::ApplicationError,
    identity::telegram::{
        MenuAccess, ReadTelegramMenu, TelegramAccounts, TelegramMode, TelegramRuntime,
        TelegramSettings, TelegramVerificationCodes, VerifyTelegramAccount,
    },
};

pub(crate) const ACCESS_LOG_TARGET: &str = "pepeunit::telegram_access";

pub struct BotPresentation {
    pub version: &'static str,
    pub frontend: String,
    pub swagger: String,
}

pub trait BotOperations: Send + Sync {
    fn metrics(&self, public_only: bool) -> impl Future<Output = Result<PublicMetrics>> + Send;
    fn list(
        &self,
        agent: &Agent,
        view: View,
        filters: &BotFilters,
        display: BotDisplay<'_>,
    ) -> impl Future<Output = Result<BotList, ApplicationError>> + Send;
    fn detail(
        &self,
        agent: &Agent,
        view: View,
        selection: Uuid,
        page: i64,
        display: BotDisplay<'_>,
        log: bool,
    ) -> impl Future<Output = Result<BotOutcome, ApplicationError>> + Send;
    fn action(
        &self,
        agent: &Agent,
        view: View,
        params: &str,
        lang: Language,
    ) -> impl Future<Output = Result<BotOutcome, ApplicationError>> + Send;
}

pub enum BotOutcome {
    Detail {
        reply: BotReply,
        parent: Option<Uuid>,
    },
    Answer(String),
    Alert(&'static str),
    Message(BotReply),
    Document(BotDocument),
    Expired,
}

pub struct BotDocument {
    pub filename: String,
    pub content: DocumentContent,
    pub caption: Option<String>,
}

pub enum DocumentContent {
    Text(String),
    File(tempfile::TempPath),
}

pub trait BotDocuments: TelegramTransport {
    fn send_document(
        &self,
        settings: &TelegramSettings,
        chat: i64,
        document: BotDocument,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub struct DispatchBot<R, T, S, C, O> {
    pub runtime: R,
    pub transport: T,
    pub state: S,
    pub codes: C,
    pub operations: O,
    pub presentation: Arc<BotPresentation>,
    chats: Vec<Mutex<()>>,
    bot_name: OnceCell<String>,
}

#[derive(Serialize)]
struct CommandMenu<'a> {
    commands: Vec<BotCommand>,
    role: Option<crate::entities::identity::UserRole>,
    is_blocked: bool,
    #[serde(skip)]
    access: &'a MenuAccess,
}

impl<'a> CommandMenu<'a> {
    fn new(access: &'a MenuAccess) -> Self {
        Self {
            commands: BotCommand::for_access(access),
            role: access.user.map(|user| user.role),
            is_blocked: access.blocked,
            access,
        }
    }
}

#[derive(Deserialize)]
struct SearchInput {
    message_id: Option<i64>,
}

impl<R, T, S, C, O> DispatchBot<R, T, S, C, O> {
    const CHAT_SHARDS: usize = 128;

    pub fn new(
        runtime: R,
        transport: T,
        state: S,
        codes: C,
        operations: O,
        presentation: Arc<BotPresentation>,
    ) -> Self {
        Self {
            runtime,
            transport,
            state,
            codes,
            operations,
            presentation,
            chats: (0..Self::CHAT_SHARDS).map(|_| Mutex::new(())).collect(),
            bot_name: OnceCell::new(),
        }
    }
}

impl<R, T, S, C, O> TelegramDispatcher for DispatchBot<R, T, S, C, O>
where
    R: TelegramRuntime + TelegramAccounts + Clone,
    T: BotDocuments,
    S: BotState,
    C: TelegramVerificationCodes + Clone,
    O: BotOperations,
{
    async fn dispatch(
        &self,
        bot: BotIdentity,
        settings: &TelegramSettings,
        mode: TelegramMode,
        update: TelegramUpdate,
    ) {
        let started = Instant::now();
        let Some(event) = update.event(bot) else {
            log_access(&update, mode, "ignored", None, started);
            return;
        };
        let shard = (event.chat.chat as u64 % Self::CHAT_SHARDS as u64) as usize;
        let _chat = self.chats[shard].lock().await;
        let mut output = Respond {
            api: &self.transport,
            settings,
            event,
            access: MenuAccess::default(),
        };
        let result = self.handle(&mut output).await;
        if let Err(error) = &result {
            let lang = output.access.language;
            let message = match error {
                ApplicationError::Fault(fault) => match fault.code {
                    ErrorCode::AccessUserNotFound => {
                        lang.text("Link your Telegram account from your Pepeunit profile first.", "Сначала привяжите Telegram в профиле Pepeunit.").to_owned()
                    }
                    ErrorCode::AccessUserBlocked => lang.text("Your Pepeunit account is blocked.", "Ваш аккаунт Pepeunit заблокирован.").to_owned(),
                    ErrorCode::UserVerificationCodeNotFound => {
                        lang.text("This link has expired. Generate a new Telegram link in Pepeunit.", "Срок действия ссылки истёк. Создайте новую ссылку на Telegram в Pepeunit.").to_owned()
                    }
                    _ => lang.fault(fault.code, fault.message.as_ref()),
                },
                ApplicationError::Internal(error) => {
                    tracing::warn!(%error, update = update.update_id, "Telegram update failed");
                    lang.text("The operation failed. Try again later.", "Не удалось выполнить операцию. Попробуйте позже.").to_owned()
                }
            };
            if let Err(error) = output.error(&message).await {
                tracing::warn!(%error, update = update.update_id, "Cannot answer Telegram update");
            }
        }
        let status = if result.is_ok() { "processed" } else { "error" };
        let error_code = result.as_ref().err().and_then(ApplicationError::error_code);
        log_access(&update, mode, status, error_code, started);
    }
}

fn log_access(
    update: &TelegramUpdate,
    mode: TelegramMode,
    status: &'static str,
    error_code: Option<u32>,
    started: Instant,
) {
    if !tracing::enabled!(target: ACCESS_LOG_TARGET, tracing::Level::INFO) {
        return;
    }
    let mode = match mode {
        TelegramMode::Webhook => "webhook",
        TelegramMode::Polling => "polling",
    };
    let kind = if update.callback_query.is_some() {
        "callback_query"
    } else if update.message.is_some() {
        "message"
    } else {
        "other"
    };
    let command = update
        .message
        .as_ref()
        .and_then(|message| message.text.as_deref())
        .and_then(|text| text.strip_prefix('/'))
        .and_then(|text| {
            text.split(|character: char| character.is_whitespace() || character == '@')
                .next()
        })
        .and_then(|name| name.parse::<TelegramCommand>().ok());
    tracing::info!(
        target: ACCESS_LOG_TARGET,
        update_id = update.update_id,
        kind,
        mode,
        command = command.as_ref().map(TelegramCommand::as_ref),
        status,
        duration_ms = started.elapsed().as_millis() as u64,
        error_code,
        "Telegram update"
    );
}

impl<R, T, S, C, O> DispatchBot<R, T, S, C, O>
where
    R: TelegramRuntime + TelegramAccounts + Clone,
    T: BotDocuments,
    S: BotState,
    C: TelegramVerificationCodes + Clone,
    O: BotOperations,
{
    async fn handle(&self, output: &mut Respond<'_, T>) -> Result<(), ApplicationError> {
        let Some((_, access)) = ReadTelegramMenu(self.runtime.clone())
            .execute(&output.event.chat.chat.to_string())
            .await?
        else {
            return Ok(());
        };
        output.access = access;
        let menu = CommandMenu::new(&access);
        self.refresh_menu(output, &menu).await?;
        if let Some(callback) = output.event.callback {
            return self
                .callback(output, callback.data.as_deref().unwrap_or_default())
                .await;
        }
        let Some(text) = output.event.message.text.as_deref() else {
            return Ok(());
        };
        if text.starts_with('/') {
            if let Some((command, args)) = self.read_command(output.settings, text).await? {
                return self.command(output, command, args, &menu).await;
            }
        } else {
            self.search_result(output, text).await?;
        }
        Ok(())
    }

    async fn refresh_menu(&self, output: &Respond<'_, T>, menu: &CommandMenu<'_>) -> Result<()> {
        let chat = output.event.chat;
        let payload = serde_json::to_value(menu)?;
        let previous = self
            .state
            .load(chat, BotStateKey::Menu)
            .await?
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
        if previous.as_ref() == Some(&payload) {
            return Ok(());
        }
        let request =
            json!({"scope": {"type": "chat", "chat_id": chat.chat}, "commands": menu.commands});
        match self
            .transport
            .call::<bool>(output.settings, "setMyCommands", &request)
            .await
        {
            Ok(true) => {
                self.state
                    .store(chat, BotStateKey::Menu, payload.to_string())
                    .await?
            }
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(chat = chat.chat, %error, "Cannot update Telegram command menu")
            }
        }
        Ok(())
    }

    async fn read_command<'a>(
        &self,
        settings: &TelegramSettings,
        text: &'a str,
    ) -> Result<Option<(TelegramCommand, Option<&'a str>)>> {
        let text = text.strip_prefix('/').unwrap_or(text);
        let (command, args) =
            text.split_once(char::is_whitespace)
                .map_or((text, None), |(command, args)| {
                    (
                        command,
                        Some(args.trim_start()).filter(|args| !args.is_empty()),
                    )
                });
        let (command, mention) = command
            .split_once('@')
            .map_or((command, None), |(name, bot)| (name, Some(bot)));
        let Ok(command) = command.parse::<TelegramCommand>() else {
            return Ok(None);
        };
        if let Some(mention) = mention {
            let actual = self
                .bot_name
                .get_or_try_init(|| async {
                    let user: TelegramUser =
                        self.transport.call(settings, "getMe", &json!({})).await?;
                    user.username.context("Telegram bot username missing")
                })
                .await?;
            if !actual.eq_ignore_ascii_case(mention) {
                return Ok(None);
            }
        }
        Ok(Some((command, args)))
    }

    async fn command(
        &self,
        output: &mut Respond<'_, T>,
        command: TelegramCommand,
        args: Option<&str>,
        menu: &CommandMenu<'_>,
    ) -> Result<(), ApplicationError> {
        let chat = output.event.chat;
        let lang = output.access.language;
        match command {
            TelegramCommand::Start if args.is_some() => {
                self.state.clear_search(chat).await?;
                let content = if menu.is_blocked {
                    lang.text(
                        "Your Pepeunit account is blocked.",
                        "Ваш аккаунт Pepeunit заблокирован.",
                    )
                } else if menu.role.is_some() {
                    lang.text(
                        "Telegram is already linked to this Pepeunit instance.",
                        "Telegram уже привязан к этому инстансу Pepeunit.",
                    )
                } else {
                    let verify = VerifyTelegramAccount {
                        accounts: self.runtime.clone(),
                        codes: self.codes.clone(),
                    };
                    let profile = verify
                        .execute(
                            &chat.chat.to_string(),
                            args.expect("Telegram verification argument"),
                        )
                        .await?;
                    let access = MenuAccess::from(&profile);
                    output.access = access;
                    self.refresh_menu(output, &CommandMenu::new(&access))
                        .await?;
                    access.language.text(
                        "Telegram is linked to your Pepeunit account.",
                        "Telegram привязан к вашему аккаунту Pepeunit.",
                    )
                };
                output
                    .reply(
                        BotReply {
                            title: content.into(),
                            ..BotReply::default()
                        },
                        None,
                        false,
                    )
                    .await?;
            }
            TelegramCommand::Start | TelegramCommand::Help => {
                self.state.clear_search(chat).await?;
                output.reply(self.help(menu), None, false).await?;
            }
            TelegramCommand::Info => {
                self.state.clear_search(chat).await?;
                let metrics = self.operations.metrics(menu.role.is_none()).await?;
                let rows = [
                    [
                        lang.text("Type", "Тип").into(),
                        lang.text("Count", "Количество").into(),
                    ],
                    [
                        lang.text("User", "Пользователи").into(),
                        metrics.user_count.to_string(),
                    ],
                    [
                        lang.text("Repo", "Репозитории").into(),
                        metrics.repo_count.to_string(),
                    ],
                    [
                        lang.text("Unit", "Аппараты").into(),
                        metrics.unit_count.to_string(),
                    ],
                    [
                        lang.text("UnitIO", "Входы и выходы").into(),
                        metrics.unit_io_count.to_string(),
                    ],
                    [
                        lang.text("Link", "Связи").into(),
                        metrics.link_count.to_string(),
                    ],
                ];
                output
                    .reply(
                        BotReply {
                            title: lang.text("Instance metrics", "Метрики инстанса").into(),
                            body: MonospaceTable::render(&rows, "", [None, None]),
                            ..BotReply::default()
                        },
                        None,
                        false,
                    )
                    .await?;
            }
            command => {
                if let Some(view) = View::command(command) {
                    self.show_list(output, view, BotFilters::default(), None)
                        .await?;
                }
            }
        }
        Ok(())
    }

    fn help(&self, menu: &CommandMenu<'_>) -> BotReply {
        let lang = menu.access.language;
        let mut rows = vec![[
            lang.text("Command", "Команда").into(),
            lang.text("Description", "Описание").into(),
        ]];
        rows.extend(menu.commands.iter().map(|entry| {
            [
                format!("/{}", entry.command.as_ref()),
                entry.description.into(),
            ]
        }));
        let mut body = MonospaceTable::render(&rows, "", [Some(10), Some(38)]);
        if menu.access.blocked {
            body.push_str(lang.text(
                "\nYour Pepeunit account is blocked.",
                "\nВаш аккаунт Pepeunit заблокирован.",
            ));
        } else if menu.role.is_none() {
            body.push_str(lang.text(
                "\nOpen your Pepeunit profile to link your Telegram account.",
                "\nОткройте профиль Pepeunit, чтобы привязать Telegram.",
            ));
        }
        let links = &self.presentation;
        let keyboard = vec![
            vec![
                Button::link(
                    lang.text("Frontend", "Веб-интерфейс"),
                    links.frontend.clone(),
                ),
                Button::link(
                    lang.text("Documentation", "Документация"),
                    "https://pepeunit.com",
                ),
            ],
            vec![Button::link("Swagger", links.swagger.clone())],
        ];
        BotReply {
            title: format!("Pepeunit {}", links.version),
            body,
            keyboard,
            body_limit: None,
        }
    }

    async fn callback(&self, output: &Respond<'_, T>, data: &str) -> Result<(), ApplicationError> {
        let lang = output.access.language;
        if data == Callback::NOOP {
            return Ok(output.answer(None, false).await?);
        }
        let Some((view, action, args)) = Callback::parse(data) else {
            return Ok(output.expired().await?);
        };
        let chat = output.event.chat;
        let message = output.event.message.message_id;
        match action {
            Callback::Action => {
                let agent = output.access.agent()?;
                let outcome = self.operations.action(&agent, view, args, lang).await?;
                self.show_outcome(output, view, 1, outcome).await?;
            }
            Callback::Item | Callback::Log => {
                let Some((uuid, page)) = Callback::item_data(args) else {
                    return Ok(output.expired().await?);
                };
                let agent = output.access.agent()?;
                let outcome = self
                    .operations
                    .detail(
                        &agent,
                        view,
                        uuid,
                        page,
                        output.display(),
                        matches!(action, Callback::Log),
                    )
                    .await?;
                self.show_outcome(output, view, page, outcome).await?;
            }
            Callback::Unit if matches!(view, View::UnitIo | View::UnitLog) => {
                let uuid = Uuid::try_parse(args).context("Invalid Unit UUID")?;
                self.show_list(
                    output,
                    view,
                    BotFilters {
                        unit_uuid: Some(uuid),
                        ..BotFilters::default()
                    },
                    None,
                )
                .await?;
            }
            Callback::Unit => output.expired().await?,
            action => {
                let mut filters = match self.filters(output, view, message).await? {
                    Some(filters) => filters,
                    None if matches!(action, Callback::Back) && view.opens_directly() => {
                        BotFilters::default()
                    }
                    None => return Ok(output.expired().await?),
                };
                match action {
                    Callback::Search => {
                        let Some(state) = view.search_state() else {
                            return Ok(output.expired().await?);
                        };
                        let message = output
                            .reply(
                                BotReply {
                                    title: lang
                                        .text("Enter a search query", "Введите запрос для поиска")
                                        .into(),
                                    keyboard: vec![vec![Button::callback(
                                        lang.text("← Cancel", "← Отмена"),
                                        Callback::Back.key(view, ""),
                                    )]],
                                    ..BotReply::default()
                                },
                                None,
                                false,
                            )
                            .await?;
                        self.save_filters(output, view, message, &filters).await?;
                        self.state.start_search(chat, state, message).await?;
                        return Ok(());
                    }
                    Callback::Back => {}
                    Callback::PrevPage => filters.page = filters.page.saturating_sub(1).max(1),
                    Callback::NextPage => filters.page = filters.page.saturating_add(1),
                    Callback::Toggle => {
                        if !filters.toggle(view, args) {
                            return Ok(output.expired().await?);
                        }
                        filters.page = 1;
                    }
                    Callback::ClearSearch => {
                        if view.search_state().is_none() {
                            return Ok(output.expired().await?);
                        }
                        filters.search_string = None;
                        filters.page = 1;
                    }
                    _ => unreachable!("List navigation action"),
                }
                self.show_list(output, view, filters, None).await?;
            }
        }
        Ok(())
    }

    async fn search_result(
        &self,
        output: &Respond<'_, T>,
        text: &str,
    ) -> Result<(), ApplicationError> {
        let chat = output.event.chat;
        let view = self
            .state
            .load(chat, BotStateKey::SearchState)
            .await?
            .as_deref()
            .and_then(View::from_search_state);
        let Some(view) = view else { return Ok(()) };
        let message = self
            .state
            .load(chat, BotStateKey::SearchData)
            .await?
            .and_then(|json| serde_json::from_str::<SearchInput>(&json).ok())
            .and_then(|input| input.message_id);
        if let Some(message) = message
            && let Some(mut filters) = self.filters(output, view, message).await?
        {
            filters.page = 1;
            filters.search_string = Some(text.trim().to_owned()).filter(|query| !query.is_empty());
            self.show_list(output, view, filters, Some(message)).await?;
            return Ok(());
        }
        self.state.clear_search(chat).await?;
        output
            .reply(
                BotReply {
                    title: output
                        .access
                        .language
                        .text(
                            "Open the list again to search.",
                            "Снова откройте список для поиска.",
                        )
                        .into(),
                    ..BotReply::default()
                },
                None,
                false,
            )
            .await?;
        Ok(())
    }

    async fn show_list(
        &self,
        output: &Respond<'_, T>,
        view: View,
        mut filters: BotFilters,
        edit: Option<i64>,
    ) -> Result<(), ApplicationError> {
        let chat = output.event.chat;
        let settings = output.settings;
        let agent = output.access.agent()?;
        let mut page = self
            .operations
            .list(&agent, view, &filters, output.display())
            .await?;
        if view == View::Control {
            self.state.clear_search(chat).await?;
            output.reply(page.reply, edit, false).await?;
            return Ok(());
        }
        let size = i64::from(settings.items_per_page);
        let total = (page.count.saturating_add(size - 1) / size).max(1);
        if filters.page > total {
            filters.page = total;
            page = self
                .operations
                .list(&agent, view, &filters, output.display())
                .await?;
        }
        page.decorate(view, &filters, total, output.access.language);
        let message = output.reply(page.reply, edit, false).await?;
        self.save_filters(output, view, message, &filters).await?;
        self.state.clear_search(chat).await?;
        Ok(())
    }

    async fn show_outcome(
        &self,
        output: &Respond<'_, T>,
        view: View,
        page: i64,
        outcome: BotOutcome,
    ) -> Result<(), ApplicationError> {
        let chat = output.event.chat;
        match outcome {
            BotOutcome::Detail { reply, parent } => {
                let old = self
                    .filters(output, view, output.event.message.message_id)
                    .await?;
                let filters = old
                    .filter(|filters| parent.is_none() || filters.unit_uuid == parent)
                    .unwrap_or_else(|| BotFilters {
                        page,
                        unit_uuid: parent,
                        ..BotFilters::default()
                    });
                let message = output.reply(reply, None, false).await?;
                self.save_filters(output, view, message, &filters).await?;
                self.state.clear_search(chat).await?;
            }
            BotOutcome::Document(document) => {
                self.transport
                    .send_document(output.settings, chat.chat, document)
                    .await?;
                output.answer(None, false).await?;
            }
            BotOutcome::Answer(text) => output.answer(Some(&text), false).await?,
            BotOutcome::Alert(text) => output.answer(Some(text), true).await?,
            BotOutcome::Message(reply) => {
                output.reply(reply, None, true).await?;
            }
            BotOutcome::Expired => output.expired().await?,
        }
        Ok(())
    }

    async fn filters(
        &self,
        output: &Respond<'_, T>,
        view: View,
        message: i64,
    ) -> Result<Option<BotFilters>> {
        let data = self
            .state
            .load(output.event.chat, BotStateKey::View(view, message))
            .await?;
        data.as_deref()
            .map(serde_json::from_str)
            .transpose()
            .context("Decode Telegram view filters")
    }

    async fn save_filters(
        &self,
        output: &Respond<'_, T>,
        view: View,
        message: i64,
        filters: &BotFilters,
    ) -> Result<()> {
        self.state
            .store(
                output.event.chat,
                BotStateKey::View(view, message),
                serde_json::to_string(filters)?,
            )
            .await
    }
}
