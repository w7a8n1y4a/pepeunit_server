use std::{env, sync::Arc};

use anyhow::Result;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    super::telegram_transport::{TOKEN, api_fixture, expect_method},
    NoTelegram, TestDatabase,
};
use crate::{
    entities::{
        identity::{Agent, UserAgent, accounts::AccessChange},
        language::Language,
        operations::OperationKind,
    },
    interface_adapters::{
        inbound::presentation::notifications::RenderNotification,
        inbound::telegram::{
            cases::{BotCases, BotJobOperations},
            catalog::BotCatalog,
            dispatch::{BotOutcome, BotPresentation, DispatchBot},
            protocol::{BotIdentity, TelegramDispatcher},
            transport::BotDisplay,
            units::UnitBotOperations,
            views::View,
        },
        outbound::{
            clickhouse::ClickHouseStore,
            redis::{
                RedisTelegramLinks, notifications::RedisNotifications,
                telegram_state::RedisTelegramState,
            },
            security::repository_vault::EncryptedRepositoryVault,
            telegram::TelegramApi,
        },
    },
    use_cases::{
        account_migration::FinishTransfer,
        errors::ApplicationError,
        identity::{
            registration::AccountAccess,
            telegram::{OfferTelegramVerification, TelegramRuntime},
        },
        instances::monitoring::ReadInstanceMetrics,
        notifications::delivery::DeliverPendingNotifications,
        operations::CreateOperation,
    },
};

struct NoActions;

impl UnitBotOperations for NoActions {
    async fn card(
        &self,
        _: &Agent,
        _: Uuid,
        _: i64,
        _: BotDisplay<'_>,
    ) -> Result<BotOutcome, ApplicationError> {
        unreachable!()
    }

    async fn action(
        &self,
        _: &Agent,
        _: Uuid,
        _: &str,
        _: Language,
    ) -> Result<BotOutcome, ApplicationError> {
        unreachable!()
    }
}

impl BotJobOperations for NoActions {
    async fn action(
        &self,
        _: &Agent,
        _: View,
        _: &str,
        _: Language,
    ) -> Result<BotOutcome, ApplicationError> {
        unreachable!()
    }
}

async fn telegram_menu_and_replies_follow_the_linked_profile_language() -> Result<()> {
    let database = TestDatabase::new().await?;
    let user = database.register(&TestDatabase::key()?).await?;
    sqlx::query("UPDATE users SET language = 'ru' WHERE uuid = $1")
        .bind(user.uuid)
        .execute(&database.sql)
        .await?;
    sqlx::query("UPDATE instance_settings SET pu_ff_telegram_bot_enable = true, pu_telegram_token = $1, pu_telegram_proxy_url = '', pu_notification_telegram_alert_text_limit = 48")
        .bind(TOKEN).execute(&database.sql).await?;
    let task = CreateOperation(database.store.clone())
        .execute(user.uuid, OperationKind::ExportAccount)
        .await?;
    let key = "1234abcd".repeat(8);
    FinishTransfer(database.store.clone())
        .execute(task, Ok(key.clone()))
        .await?;
    DeliverPendingNotifications {
        store: database.store.clone(),
        renderer: RenderNotification,
        publisher: RedisNotifications::new(&database.redis)?,
        telegram: NoTelegram,
    }
    .execute()
    .await?;
    let (notice, table): (Uuid, String) = sqlx::query_as(
        "SELECT uuid, table_text FROM notifications WHERE user_uuid = $1 AND type = 'ExportAccount' AND is_processed",
    ).bind(user.uuid).fetch_one(&database.sql).await?;
    assert!(table.contains(&key));
    let codes = RedisTelegramLinks::new(&database.redis)?;
    let verification = OfferTelegramVerification {
        runtime: database.store.clone(),
        codes: codes.clone(),
    }
    .execute(&Agent::User(UserAgent {
        uuid: user.uuid,
        role: user.role,
    }))
    .await?;
    let (api, mut requests) = api_fixture().await?;
    let settings = database.store.telegram_settings().await?;
    let presentation = Arc::new(BotPresentation {
        version: "fixture",
        frontend: "https://frontend.test".into(),
        swagger: "https://api.test".into(),
    });
    let dispatcher = DispatchBot::new(
        database.store.clone(),
        TelegramApi::with_origin(database.store.clone(), &format!("http://{api}")),
        RedisTelegramState::new(&database.redis)?,
        codes,
        BotCases {
            catalog: BotCatalog {
                store: database.store.clone(),
                vault: EncryptedRepositoryVault::new(None),
                history: ClickHouseStore::new(&env::var("PEPEUNIT_TEST_CLICKHOUSE_URL")?)?,
                reserved_inputs: Arc::from([]),
                presentation: presentation.clone(),
            },
            metrics: ReadInstanceMetrics::new(database.store.clone()),
            unit: NoActions,
            jobs: NoActions,
        },
        presentation,
    );
    let chat = (user.uuid.as_u128() % 1_000_000_000) as i64 + 1;
    let send = async |text: &str| {
        let message = json!({"message_id":91,"chat":{"id":chat,"type":"private"},"text":text});
        let update = if text.starts_with('/') {
            json!({"update_id":42,"message":message})
        } else {
            json!({"update_id":42,"callback_query":{"id":"fixture","from":{"id":chat},"message":message,"data":text}})
        };
        dispatcher
            .dispatch(
                BotIdentity { id: 42 },
                &settings,
                settings.mode,
                serde_json::from_value(update).unwrap(),
            )
            .await;
    };
    send("/help").await;
    let menu = expect_method(&mut requests, "setMyCommands").await?;
    assert_eq!(
        menu["commands"][1]["description"],
        "Show available commands"
    );
    let reply = expect_method(&mut requests, "sendMessage").await?;
    assert!(
        reply["text"]
            .as_str()
            .unwrap()
            .contains("Open your Pepeunit profile")
    );

    send(&format!("/start {}", verification.code)).await;
    let menu = expect_method(&mut requests, "setMyCommands").await?;
    assert_eq!(
        menu["commands"][1],
        json!({"command":"help","description":"Показать доступные команды"})
    );
    let linked = expect_method(&mut requests, "sendMessage").await?;
    assert!(
        linked["text"]
            .as_str()
            .unwrap()
            .contains("Telegram привязан")
    );

    send("/repo").await;
    let list = expect_method(&mut requests, "sendMessage").await?;
    assert!(list["text"].as_str().unwrap().contains("Репозитории"));
    let keyboard = &list["reply_markup"]["inline_keyboard"];
    assert_eq!(
        keyboard[0][0],
        json!({"text":"🔍 Поиск","callback_data":"Repo_search"})
    );
    assert_eq!(
        keyboard[1][0],
        json!({"text":"🟢 Приватный","callback_data":"Repo_toggle_Private"})
    );
    send("Repo_toggle_Private").await;
    let edited = expect_method(&mut requests, "editMessageText").await?;
    assert_eq!(
        edited["reply_markup"]["inline_keyboard"][1][0]["text"],
        "🔴 Приватный"
    );
    expect_method(&mut requests, "answerCallbackQuery").await?;

    send("expired").await;
    let alert = expect_method(&mut requests, "answerCallbackQuery").await?;
    assert_eq!(alert["show_alert"], true);
    assert!(alert["text"].as_str().unwrap().contains("Меню устарело"));

    send("/alerts").await;
    let list = expect_method(&mut requests, "sendMessage").await?;
    assert!(list["text"].as_str().unwrap().contains("Уведомления"));
    let item = format!("Notification_uuid_{notice}_1");
    let buttons = list["reply_markup"]["inline_keyboard"].as_array().unwrap();
    assert!(buttons.iter().any(|row| row[0]["callback_data"] == item));
    send(&item).await;
    let detail = expect_method(&mut requests, "editMessageText").await?;
    assert_eq!(detail["parse_mode"], "HTML");
    let text = detail["text"].as_str().unwrap();
    assert!(text.ends_with(&format!("<pre>{table}</pre>")));
    assert_eq!(text.matches(&key).count(), 1);
    expect_method(&mut requests, "answerCallbackQuery").await?;

    sqlx::query("UPDATE users SET language = NULL WHERE uuid = $1")
        .bind(user.uuid)
        .execute(&database.sql)
        .await?;
    send("/info").await;
    let menu = expect_method(&mut requests, "setMyCommands").await?;
    assert_eq!(
        menu["commands"][1]["description"],
        "Show available commands"
    );
    let info = expect_method(&mut requests, "sendMessage").await?;
    assert!(info["text"].as_str().unwrap().contains("Instance metrics"));

    sqlx::query("UPDATE users SET language = 'ru' WHERE uuid = $1")
        .bind(user.uuid)
        .execute(&database.sql)
        .await?;
    database
        .store
        .set_access(user.uuid, AccessChange::Block)
        .await?;
    send("/repo").await;
    let menu = expect_method(&mut requests, "setMyCommands").await?;
    assert_eq!(menu["commands"].as_array().map(Vec::<Value>::len), Some(3));
    let blocked = expect_method(&mut requests, "sendMessage").await?;
    assert_eq!(blocked["text"], "Ваш аккаунт Pepeunit заблокирован.");
    Ok(())
}

cases! {
    async telegram_menu_and_replies_follow_the_linked_profile_language,
}
