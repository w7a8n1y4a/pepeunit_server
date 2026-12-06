use std::{env, future::Future, sync::LazyLock, time::Duration};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use openssl::{
    pkey::{KeyType, PKey, Private},
    rand::rand_bytes,
    sign::Signer,
};
use reqwest::{
    Client, Method, RequestBuilder, Response, StatusCode, header::RETRY_AFTER, multipart,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::time::{Instant, sleep_until, timeout_at};

use crate::interface_adapters::inbound::http::rate_limit::MODE_HEADER;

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
    pub const CURRENT: &str = "/instances/current";
    pub const EVENT_TIMEOUT: Duration = Duration::from_secs(35);
    const POLL_INTERVAL: Duration = Duration::from_millis(500);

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
        let app = env::var("PU_APP_PREFIX").unwrap_or_else(|_| "/pepeunit".into());
        let api = env::var("PU_API_V1_PREFIX").unwrap_or_else(|_| "/api/v1".into());
        Self::new(format!("{scheme}://{domain}{app}{api}"))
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

    pub fn upload(
        &self,
        path: &str,
        token: Option<&str>,
        field: &str,
        name: &str,
        data: Vec<u8>,
    ) -> RequestBuilder {
        let file = multipart::Part::bytes(data).file_name(name.to_owned());
        self.request(Method::POST, path, token)
            .multipart(multipart::Form::new().part(field.to_owned(), file))
    }

    async fn send(request: RequestBuilder, expected: StatusCode) -> Result<(String, Response)> {
        let (client, request) = request.build_split();
        let mut request = request?;
        let operation = format!("{} {}", request.method(), request.url().path());
        let deadline = Instant::now() + Self::EVENT_TIMEOUT;
        loop {
            let retry = request.try_clone();
            let response = client
                .execute(request)
                .await
                .map_err(reqwest::Error::without_url)
                .with_context(|| operation.clone())?;
            if response.status() != StatusCode::TOO_MANY_REQUESTS
                || response.status() == expected
                || response
                    .headers()
                    .get(MODE_HEADER)
                    .is_none_or(|mode| mode != "enforce")
            {
                return Ok((operation, response));
            }
            let retry_at = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .filter(|&seconds| seconds > 0)
                .and_then(|seconds| Instant::now().checked_add(Duration::from_secs(seconds)))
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
        const RETRY_DELAY: Duration = Duration::from_secs(1);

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
                "[cleanup] Retrying after a gateway timeout or connection loss (attempt {} of {attempts})",
                attempt + 1
            );
            tokio::time::sleep(RETRY_DELAY).await;
        }
        Self::expect(request, StatusCode::NO_CONTENT).await
    }

    fn retryable_cleanup(removal: &Result<(String, Response)>) -> bool {
        match removal {
            Ok((_, response)) => response.status() == StatusCode::GATEWAY_TIMEOUT,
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
            let error = response.json::<Value>().await.unwrap_or_default();
            anyhow::bail!(
                "{operation} returned {actual} (error_code={}), expected {status}",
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
        let body = response.json::<Value>().await.unwrap_or_default();
        let expected = Self::error_codes()[code]
            .as_u64()
            .context("Missing expected error code")?;
        ensure!(
            actual == status && body["error_code"] == expected,
            "{operation} returned {actual} (error_code={}), expected {status} ({code})",
            body["error_code"]
        );
        Ok(())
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

    pub async fn wait<F, ResponseFuture>(
        wait: Duration,
        description: &str,
        mut read: F,
        ready: impl Fn(&Value) -> bool,
    ) -> Result<Value>
    where
        F: FnMut() -> ResponseFuture,
        ResponseFuture: Future<Output = Result<Value>>,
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
            self.request(Method::POST, "/users/auth/challenge", None)
                .json(&json!({"hash_public_key": key.hash})),
            StatusCode::OK,
        )
        .await?;
        Ok(Self::field(&row, "challenge")?.to_owned())
    }

    pub fn authenticate(&self, key: &UserKey, challenge: &str) -> Result<RequestBuilder> {
        let signature =
            Signer::new_without_digest(&key.key)?.sign_oneshot_to_vec(challenge.as_bytes())?;
        Ok(self
            .request(Method::POST, "/users/auth", None)
            .json(&json!({
                "challenge": challenge, "signature": STANDARD.encode(signature),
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
