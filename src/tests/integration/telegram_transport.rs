use std::{net::SocketAddr, sync::Arc, time::Duration};

use crate::{
    frameworks::telegram_jobs::TelegramBotJob,
    interface_adapters::{
        inbound::{
            http::telegram_webhook::TelegramWebhook,
            telegram::protocol::{BotIdentity, TelegramDispatcher, TelegramUpdate},
        },
        outbound::telegram::TelegramApi,
    },
    use_cases::{
        identity::telegram::{
            ReadTelegramUpdateSettings, TelegramMode, TelegramRuntime, TelegramSettings,
        },
        instances::{HttpTimeouts, InstanceHttpRuntime},
    },
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{Path, State},
    routing::post,
};
use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinHandle,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

pub(super) const TOKEN: &str = "42:telegram-fixture";
const SECRET: &str = "fixture-webhook-secret";
const CALLBACK: &str = "/api/v1/bot";
const DEADLINE: Duration = Duration::from_secs(5);

#[derive(Clone)]
struct Runtime(TelegramSettings);

impl Runtime {
    fn new(mode: TelegramMode, proxy: String) -> Self {
        Self(TelegramSettings {
            enabled: true,
            link: String::new(),
            token: TOKEN.to_owned(),
            proxy,
            mode,
            items_per_page: 5,
            entity_header_chars: 20,
            commit_chars: 7,
            alert_text_limit: 1000,
        })
    }
}

impl TelegramRuntime for Runtime {
    async fn telegram_settings(&self) -> Result<TelegramSettings> {
        Ok(self.0.clone())
    }
}

impl InstanceHttpRuntime for Runtime {
    async fn http_timeouts(&self) -> Result<HttpTimeouts> {
        Ok(HttpTimeouts {
            connect: DEADLINE,
            request: DEADLINE,
        })
    }
}

struct Dispatch(mpsc::UnboundedSender<(TelegramMode, i64)>);

impl TelegramDispatcher for Dispatch {
    async fn dispatch(
        &self,
        _: BotIdentity,
        _: &TelegramSettings,
        mode: TelegramMode,
        update: TelegramUpdate,
    ) {
        self.0
            .send((mode, update.update_id))
            .expect("Keep the test dispatcher receiver open");
    }
}

type Requests = mpsc::UnboundedReceiver<(String, Value)>;

pub(super) async fn api_fixture() -> Result<(SocketAddr, Requests)> {
    let (sent, received) = mpsc::unbounded_channel();
    let router = Router::new()
        .route(&format!("/bot{TOKEN}/{{method}}"), post(bot_api))
        .with_state(sent);
    Ok((listen(router).await?, received))
}

async fn bot_api(
    Path(method): Path<String>,
    State(sent): State<mpsc::UnboundedSender<(String, Value)>>,
    Json(body): Json<Value>,
) -> Json<Value> {
    let result = match method.as_str() {
        "getWebhookInfo" => json!({"url": "", "allowed_updates": []}),
        "getUpdates" if body["offset"].is_null() => json!([{"update_id": 42}]),
        "getUpdates" => json!([]),
        "setMyCommands" | "setWebhook" | "deleteWebhook" | "answerCallbackQuery" => json!(true),
        "sendMessage" | "editMessageText" => json!({"message_id": 91}),
        _ => {
            return Json(
                json!({"ok": false, "description": "Unexpected method", "error_code": 400}),
            );
        }
    };
    let _ = sent.send((method, body));
    Json(json!({"ok": true, "result": result}))
}

async fn listen(router: Router) -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = listener.local_addr()?;
    tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("Serve test HTTP fixture");
    });
    Ok(endpoint)
}

pub(super) async fn expect_method(requests: &mut Requests, expected: &str) -> Result<Value> {
    let (method, body) = timeout(DEADLINE, requests.recv())
        .await?
        .context("Telegram Bot API request")?;
    assert_eq!(method, expected);
    Ok(body)
}

fn start(
    runtime: Runtime,
    origin: &str,
    dispatcher: Arc<Dispatch>,
    webhook: String,
) -> (CancellationToken, JoinHandle<()>) {
    let stop = CancellationToken::new();
    let task = TelegramBotJob {
        api: TelegramApi::with_origin(runtime.clone(), origin),
        settings: runtime.0.clone(),
        update_settings: ReadTelegramUpdateSettings(runtime),
        dispatcher,
        bot: BotIdentity::from_token(TOKEN).unwrap(),
        webhook,
        secret: SECRET.to_owned(),
    }
    .spawn(stop.clone());
    (stop, task)
}

async fn registers_the_webhook_and_dispatches_only_authenticated_updates() -> Result<()> {
    let (bot_api, mut requests) = api_fixture().await?;
    let runtime = Runtime::new(TelegramMode::Webhook, String::new());
    let (sent, mut dispatch) = mpsc::unbounded_channel();
    let dispatcher = Arc::new(Dispatch(sent));
    let endpoint = listen(
        TelegramWebhook {
            update_settings: ReadTelegramUpdateSettings(runtime.clone()),
            dispatcher: dispatcher.clone(),
            settings: runtime.0.clone(),
            bot: BotIdentity::from_token(TOKEN).unwrap(),
            secret: SECRET.to_owned(),
        }
        .router("/api/v1"),
    )
    .await?;
    let webhook = format!("http://{endpoint}{CALLBACK}");
    let (stop, job) = start(
        runtime,
        &format!("http://{bot_api}"),
        dispatcher,
        webhook.clone(),
    );
    expect_method(&mut requests, "setMyCommands").await?;
    expect_method(&mut requests, "getWebhookInfo").await?;
    let registration = expect_method(&mut requests, "setWebhook").await?;
    assert_eq!(registration["url"], webhook);
    assert_eq!(registration["secret_token"], SECRET);
    assert_eq!(
        registration["allowed_updates"],
        json!(["callback_query", "message"])
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(DEADLINE)
        .build()?;
    let request = || client.post(&webhook).json(&json!({"update_id": 17}));
    assert_eq!(request().send().await?.status(), StatusCode::FORBIDDEN);
    assert!(dispatch.try_recv().is_err());
    assert_eq!(
        request()
            .header("x-telegram-bot-api-secret-token", SECRET)
            .send()
            .await?
            .status(),
        StatusCode::NO_CONTENT
    );
    assert!(matches!(
        timeout(DEADLINE, dispatch.recv()).await?,
        Some((TelegramMode::Webhook, 17))
    ));
    stop.cancel();
    timeout(DEADLINE, job).await??;
    Ok(())
}

async fn polling_deletes_the_webhook_and_advances_the_offset() -> Result<()> {
    verify_polling(false).await
}

async fn polling_uses_the_configured_socks_proxy_with_remote_dns() -> Result<()> {
    verify_polling(true).await
}

async fn verify_polling(proxied: bool) -> Result<()> {
    let (bot_api, mut requests) = api_fixture().await?;
    let (origin, proxy) = if proxied {
        let socket = TcpListener::bind("127.0.0.1:0").await?;
        let via = socket.local_addr()?;
        tokio::spawn(async move {
            while let Ok((connection, _)) = socket.accept().await {
                tokio::spawn(socks_route(connection, bot_api));
            }
        });
        (
            format!("http://telegram.fixture:{}", bot_api.port()),
            format!("socks5://{via}"),
        )
    } else {
        (format!("http://{bot_api}"), String::new())
    };
    let runtime = Runtime::new(TelegramMode::Polling, proxy);
    let (sent, mut dispatch) = mpsc::unbounded_channel();
    let (stop, job) = start(runtime, &origin, Arc::new(Dispatch(sent)), String::new());
    expect_method(&mut requests, "setMyCommands").await?;
    expect_method(&mut requests, "deleteWebhook").await?;
    let first = expect_method(&mut requests, "getUpdates").await?;
    assert!(first["offset"].is_null());
    assert!(matches!(
        timeout(DEADLINE, dispatch.recv()).await?,
        Some((TelegramMode::Polling, 42))
    ));
    let next = expect_method(&mut requests, "getUpdates").await?;
    assert_eq!(next["offset"], 43);
    stop.cancel();
    timeout(DEADLINE, job).await??;
    Ok(())
}

async fn socks_route(mut connection: TcpStream, target: SocketAddr) -> Result<()> {
    ensure!(connection.read_u8().await? == 5, "Use SOCKS5");
    let mut methods = vec![0; usize::from(connection.read_u8().await?)];
    connection.read_exact(&mut methods).await?;
    ensure!(
        methods.contains(&0),
        "Use the unauthenticated fixture proxy"
    );
    connection.write_all(&[5, 0]).await?;
    let mut header = [0; 4];
    connection.read_exact(&mut header).await?;
    ensure!(
        header == [5, 1, 0, 3],
        "Resolve Telegram through the SOCKS5 proxy"
    );
    let mut domain = vec![0; usize::from(connection.read_u8().await?)];
    connection.read_exact(&mut domain).await?;
    ensure!(
        domain == b"telegram.fixture" && connection.read_u16().await? == target.port(),
        "Only proxy the test Bot API"
    );
    let mut upstream = TcpStream::connect(target).await?;
    connection
        .write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 0])
        .await?;
    tokio::io::copy_bidirectional(&mut connection, &mut upstream).await?;
    Ok(())
}

async fn telegram_notices_preserve_table_spacing_and_the_complete_export_key() -> Result<()> {
    use crate::{
        entities::language::Language, use_cases::notifications::delivery::TelegramAlertText,
    };
    let (origin, mut requests) = api_fixture().await?;
    let runtime = Runtime::new(TelegramMode::Webhook, String::new());
    let api = TelegramApi::with_origin(runtime.clone(), &format!("http://{origin}"));
    let key = "f5".repeat(32);
    let table = format!("| Статус    | a & <b> |\n| Результат | {key} |");
    for (notice, expected) in [
        (
            TelegramAlertText::Table(table),
            format!("<pre>| Статус    | a &amp; &lt;b&gt; |\n| Результат | {key} |</pre>"),
        ),
        (
            TelegramAlertText::ExportKey(Language::Ru, key.clone()),
            format!("Экспорт аккаунта: Успешно: Ключ: <code>{key}</code>"),
        ),
        (
            TelegramAlertText::Message("1 < 2 & 3 > 2".into()),
            "1 &lt; 2 &amp; 3 &gt; 2".into(),
        ),
    ] {
        api.send_alert(&runtime.0, "42", &notice.render(4096))
            .await?;
        let sent = expect_method(&mut requests, "sendMessage").await?;
        assert_eq!(sent["parse_mode"], "HTML");
        assert_eq!(sent["text"], expected);
    }
    Ok(())
}

cases! {
    async telegram_notices_preserve_table_spacing_and_the_complete_export_key,
    async registers_the_webhook_and_dispatches_only_authenticated_updates,
    async polling_deletes_the_webhook_and_advances_the_offset,
    async polling_uses_the_configured_socks_proxy_with_remote_dns,
}
