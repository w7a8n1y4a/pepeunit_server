use std::{cell::Cell, env, fmt::Write, future::Future, sync::LazyLock, time::Duration};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::BytesMut;
use futures_util::{TryStreamExt, future::ready};
use openssl::{
    pkey::{KeyType, PKey, Private},
    rand::rand_bytes,
    sign::Signer,
};
use reqwest::{
    Client, Method, RequestBuilder, Response, StatusCode,
    header::{CONTENT_TYPE, RETRY_AFTER, SERVER},
    multipart,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::time::{Instant, sleep_until, timeout_at};
use uuid::Uuid;

use crate::interface_adapters::inbound::http::{
    API_V1_PATH, REQUEST_ID_HEADER, rate_limit::MODE_HEADER,
};

tokio::task_local! {
    static NEXT_REQUEST: Cell<Instant>;
}

#[derive(Clone)]
pub(crate) struct Api {
    http: Client,
    base_url: String,
}

pub(crate) struct UserKey {
    key: PKey<Private>,
    pub public_key: String,
    pub hash: String,
}

pub(super) struct Account {
    pub uuid: String,
    pub token: String,
    pub login: String,
    pub key: UserKey,
}

pub(super) struct Repo {
    pub uuid: String,
    pub branch: String,
    pub tag: String,
    pub tag_uuid: String,
    pub asset: String,
    pub created: bool,
}

impl Repo {
    pub fn take_tag(&mut self, row: &Value) -> Result<()> {
        self.tag = Api::field(row, "tag_name")?.to_owned();
        self.tag_uuid = Api::field(row, "uuid")?.to_owned();
        self.asset.clear();
        Ok(())
    }
}

impl Api {
    pub const INSTANCE: &str = "/instance";
    pub const EVENT_TIMEOUT: Duration = Duration::from_secs(35);
    const POLL_INTERVAL: Duration = Duration::from_millis(500);
    const REQUEST_SPACING: Duration = Duration::from_millis(50);
    const PROXY_RETRIES: u8 = 3;

    pub(crate) async fn paced<T>(suite: impl Future<Output = T>) -> T {
        NEXT_REQUEST.scope(Cell::new(Instant::now()), suite).await
    }

    async fn wait_for_slot() {
        let now = Instant::now();
        if let Ok(at) = NEXT_REQUEST.try_with(|next| {
            let at = next.get().max(now);
            next.set(at + Self::REQUEST_SPACING);
            at
        }) && at > now
        {
            sleep_until(at).await;
        }
    }

    pub fn from_env() -> Result<Self> {
        if let Ok(url) = env::var("PU_TEST_API_E2E_BASE_URL") {
            return Self::new(url);
        }
        let domain = env::var("PU_DOMAIN").context("Set PU_DOMAIN")?;
        let scheme = if Self::enabled("PU_SECURE") {
            "https"
        } else {
            "http"
        };
        Self::new(format!("{scheme}://{domain}{API_V1_PATH}"))
    }

    pub fn new(base_url: String) -> Result<Self> {
        let base_url = base_url.trim_end_matches('/').to_owned();
        let url = reqwest::Url::parse(&base_url)?;
        ensure!(
            matches!(url.scheme(), "http" | "https"),
            "Use an HTTP(S) API URL"
        );
        let http = Client::builder()
            .timeout(Duration::from_secs(25))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self { http, base_url })
    }

    pub(crate) fn target(&self) -> String {
        Self::display_url(&self.base_url)
    }

    pub(super) fn base(&self) -> Result<reqwest::Url> {
        Ok(reqwest::Url::parse(&self.base_url)?)
    }

    pub(crate) fn display_url(value: &str) -> String {
        let Ok(mut url) = reqwest::Url::parse(value) else {
            return "[invalid URL]".into();
        };
        let _ = url.set_password(None);
        let _ = url.set_username("");
        url.set_query(None);
        url.set_fragment(None);
        url.into()
    }

    pub fn request(&self, method: Method, path: &str, token: Option<&str>) -> RequestBuilder {
        let mut request = self
            .http
            .request(method, format!("{}{path}", self.base_url));
        if let Some(token) = token {
            request = request.header("x-auth-token", token);
        }
        request
    }

    pub async fn upload(
        &self,
        method: Method,
        path: &str,
        token: Option<&str>,
        field: &str,
        name: &str,
        data: Vec<u8>,
    ) -> Result<RequestBuilder> {
        let file = multipart::Part::bytes(data).file_name(name.to_owned());
        let form = multipart::Form::new().part(field.to_owned(), file);
        let content_type = format!("multipart/form-data; boundary={}", form.boundary());
        let body = form
            .into_stream()
            .try_fold(BytesMut::new(), |mut body, chunk| {
                body.extend_from_slice(&chunk);
                ready(Ok(body))
            })
            .await
            .context("Encode the API E2E multipart request")?
            .freeze();
        Ok(self
            .request(method, path, token)
            .header(CONTENT_TYPE, content_type)
            .body(body))
    }

    fn retry_delay(response: &Response, proxy_retries: &mut u8) -> Option<Duration> {
        let headers = response.headers();
        if let Some(mode) = headers.get(MODE_HEADER) {
            if mode != "enforce" {
                return None;
            }
        } else {
            if NEXT_REQUEST.try_with(|_| ()).is_err()
                || headers.contains_key(REQUEST_ID_HEADER)
                || !headers.get(SERVER)?.as_bytes().starts_with(b"nginx")
                || !headers
                    .get(CONTENT_TYPE)?
                    .as_bytes()
                    .starts_with(b"text/html")
            {
                return None;
            }
            *proxy_retries = proxy_retries.checked_sub(1)?;
            if !headers.contains_key(RETRY_AFTER) {
                return Some(Duration::from_secs(1));
            }
        }
        let seconds = headers
            .get(RETRY_AFTER)?
            .to_str()
            .ok()?
            .parse::<u64>()
            .ok()?;
        (seconds > 0).then(|| Duration::from_secs(seconds))
    }

    async fn send(request: RequestBuilder, expected: StatusCode) -> Result<(String, Response)> {
        let (client, request) = request.build_split();
        let mut request = request?;
        let operation = format!("{} {}", request.method(), request.url().path());
        let deadline = Instant::now() + Self::EVENT_TIMEOUT;
        let mut proxy_retries = Self::PROXY_RETRIES;
        loop {
            Self::wait_for_slot().await;
            let retry = request.try_clone();
            let response = client
                .execute(request)
                .await
                .map_err(reqwest::Error::without_url)
                .with_context(|| operation.clone())?;
            if response.status() != StatusCode::TOO_MANY_REQUESTS || response.status() == expected {
                return Ok((operation, response));
            }
            let retry_at = Self::retry_delay(&response, &mut proxy_retries)
                .and_then(|delay| Instant::now().checked_add(delay))
                .filter(|&retry_at| retry_at <= deadline);
            let (Some(next), Some(retry_at)) = (retry, retry_at) else {
                return Ok((operation, response));
            };
            drop(response);
            sleep_until(retry_at).await;
            request = next;
        }
    }

    pub async fn expect(request: RequestBuilder, status: StatusCode) -> Result<Response> {
        let (operation, response) = Self::send(request, status).await?;
        Self::expect_status(operation, response, status).await
    }

    pub async fn expect_cleanup(request: RequestBuilder, attempts: usize) -> Result<Response> {
        const RETRY_DELAY: Duration = Duration::from_secs(5);

        for attempt in 1..attempts {
            let Some(request) = request.try_clone() else {
                break;
            };
            let removal = Self::send(request, StatusCode::NO_CONTENT).await;
            if !Self::retryable_cleanup(&removal) {
                let (operation, response) = removal?;
                return Self::expect_status(operation, response, StatusCode::NO_CONTENT).await;
            }
            eprintln!(
                "[cleanup] Retrying after a gateway error or connection loss (attempt {} of {attempts})",
                attempt + 1
            );
            tokio::time::sleep(RETRY_DELAY).await;
        }
        Self::expect(request, StatusCode::NO_CONTENT).await
    }

    fn retryable_cleanup(removal: &Result<(String, Response)>) -> bool {
        match removal {
            Ok((_, response)) => matches!(
                response.status(),
                StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT
            ),
            Err(error) => error.chain().any(|cause| {
                use std::io::{Error, ErrorKind};

                cause
                    .downcast_ref::<reqwest::Error>()
                    .is_some_and(|error| error.is_timeout())
                    || cause.downcast_ref::<Error>().is_some_and(|error| {
                        matches!(
                            error.kind(),
                            ErrorKind::ConnectionReset | ErrorKind::UnexpectedEof
                        )
                    })
            }),
        }
    }

    async fn expect_status(
        operation: String,
        response: Response,
        status: StatusCode,
    ) -> Result<Response> {
        let actual = response.status();
        if actual != status {
            let diagnostics = Self::error_diagnostics(&response);
            let error = response.json::<Value>().await.unwrap_or_default();
            anyhow::bail!(
                "{operation} returned {actual} (error_code={}{diagnostics}), expected {status}",
                error["error_code"]
            );
        }
        Ok(response)
    }

    pub async fn expect_error(
        request: RequestBuilder,
        status: StatusCode,
        code: &str,
    ) -> Result<()> {
        let (operation, response) = Self::send(request, status).await?;
        let actual = response.status();
        let diagnostics = Self::error_diagnostics(&response);
        let body = response.json::<Value>().await.unwrap_or_default();
        let expected = Self::error_codes()[code]
            .as_u64()
            .context("Missing expected error code")?;
        ensure!(
            actual == status && body["error_code"] == expected,
            "{operation} returned {actual} (error_code={}{diagnostics}), expected {status} ({code})",
            body["error_code"]
        );
        Ok(())
    }

    pub(crate) fn error_diagnostics(response: &Response) -> String {
        let headers = response.headers();
        let mut diagnostics = String::new();
        if let Some(id) = headers
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<Uuid>().ok())
        {
            let _ = write!(diagnostics, ", request_id={id}");
        }
        if let Some(seconds) = headers
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
        {
            let _ = write!(diagnostics, ", retry_after={seconds}s");
        }
        diagnostics
    }

    pub async fn json(request: RequestBuilder, status: StatusCode) -> Result<Value> {
        let response = Self::expect(request, status).await?;
        let path = response.url().path().to_owned();
        response
            .json()
            .await
            .map_err(reqwest::Error::without_url)
            .with_context(|| format!("Decode JSON response from {path}"))
    }

    pub async fn get(&self, path: &str, token: Option<&str>) -> Result<Value> {
        Self::json(self.request(Method::GET, path, token), StatusCode::OK).await
    }

    pub async fn wait<T, F, ResponseFuture>(
        wait: Duration,
        description: &str,
        mut read: F,
        ready: impl Fn(&T) -> bool,
    ) -> Result<T>
    where
        F: FnMut() -> ResponseFuture,
        ResponseFuture: Future<Output = Result<T>>,
    {
        let deadline = Instant::now() + wait;
        let mut transport_error = None;
        while Instant::now() < deadline {
            match timeout_at(deadline, read()).await {
                Ok(Ok(value)) if ready(&value) => return Ok(value),
                Ok(Ok(_)) => transport_error = None,
                Ok(Err(error))
                    if error
                        .downcast_ref::<reqwest::Error>()
                        .is_some_and(|error| error.is_connect() || error.is_timeout()) =>
                {
                    transport_error = Some(error);
                }
                Ok(Err(error)) => return Err(error),
                Err(_) => break,
            }
            sleep_until((Instant::now() + Self::POLL_INTERVAL).min(deadline)).await;
        }
        let message = format!("{description} after {} s", wait.as_secs());
        match transport_error {
            Some(error) => Err(error.context(message)),
            None => Err(anyhow::anyhow!(message)),
        }
    }

    pub async fn register(&self, key: &UserKey) -> Result<Value> {
        Self::json(
            self.request(Method::POST, "/users", None)
                .json(&json!({"public_key": key.public_key})),
            StatusCode::CREATED,
        )
        .await
    }

    pub async fn challenge(&self, key: &UserKey) -> Result<String> {
        let row = Self::json(
            self.request(Method::POST, "/auth/challenge", None)
                .json(&json!({"hash_public_key": key.hash})),
            StatusCode::OK,
        )
        .await?;
        Ok(Self::field(&row, "challenge")?.to_owned())
    }

    pub fn authenticate(&self, key: &UserKey, challenge: &str) -> Result<RequestBuilder> {
        let signature = key.sign(challenge)?;
        Ok(self
            .request(Method::POST, "/auth/token", None)
            .json(&json!({
                "challenge": challenge, "signature": signature,
            })))
    }

    pub fn field<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
        value[field]
            .as_str()
            .with_context(|| format!("Missing string field {field}"))
    }

    pub fn error_codes() -> &'static Value {
        static CODES: LazyLock<Value> = LazyLock::new(|| {
            serde_json::from_str(include_str!("data/error_codes.json"))
                .expect("Valid API error catalog")
        });
        &CODES
    }

    pub fn enabled(name: &str) -> bool {
        env::var(name).is_ok_and(|value| {
            matches!(
                value.to_ascii_lowercase().as_str(),
                "1" | "true" | "on" | "yes"
            )
        })
    }
}

impl UserKey {
    pub fn sign(&self, text: &str) -> Result<String> {
        Ok(STANDARD
            .encode(Signer::new_without_digest(&self.key)?.sign_oneshot_to_vec(text.as_bytes())?))
    }

    pub fn generate() -> Result<Self> {
        let mut seed = [0; 32];
        rand_bytes(&mut seed)?;
        let key = PKey::private_key_from_seed(None, KeyType::ML_DSA_87, None, &seed)?;
        let public = key.raw_public_key()?;
        let hash = format!("{:x}", Sha256::digest(&public));
        let public_key = STANDARD.encode(public);
        Ok(Self {
            key,
            public_key,
            hash,
        })
    }
}
