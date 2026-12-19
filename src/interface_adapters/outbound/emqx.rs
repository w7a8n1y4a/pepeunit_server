use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode, header, redirect::Policy};
use serde::Deserialize;
use serde_json::{Value, json};

use super::redis::broker_acl::BrokerAcl;
use crate::entities::instances::RuntimePublicSettings;
use crate::interface_adapters::inbound::http::mqtt::MQTT_CONNECT_ACTION;
use crate::use_cases::instances::HttpTimeouts;

#[derive(Clone)]
pub struct EmqxManagement {
    pub origin: String,
    pub username: String,
    pub password: String,
}

#[derive(Clone)]
pub struct EmqxEnvironment {
    pub management: EmqxManagement,
    pub auth_endpoint: String,
    pub secure_auth: bool,
    pub redis_url: String,
}

pub struct EmqxProvisioning<'a> {
    pub environment: &'a EmqxEnvironment,
    pub domain: &'a str,
    pub redis: &'a str,
    pub backend_token: &'a str,
    pub broker_secret: &'a str,
    pub settings: &'a RuntimePublicSettings,
    pub timeouts: HttpTimeouts,
}

pub(crate) struct Management<'a> {
    client: Client,
    origin: &'a str,
    bearer: String,
}

#[derive(Deserialize)]
struct Login {
    token: String,
}

#[derive(Deserialize)]
struct Authenticator {
    id: String,
}

#[derive(Clone, Copy, Default, Deserialize)]
pub(crate) struct BrokerCounters {
    #[serde(rename = "messages.received")]
    pub received: u64,
    #[serde(rename = "messages.publish")]
    pub published: u64,
    #[serde(rename = "packets.publish.sent")]
    pub sent: u64,
    #[serde(rename = "messages.dropped.quota_exceeded")]
    pub quota_exceeded: u64,
    #[serde(rename = "messages.dropped.no_subscribers")]
    pub no_subscriber: u64,
    #[serde(rename = "packets.publish.auth_error")]
    pub publish_denied: u64,
    #[serde(rename = "delivery.dropped")]
    pub delivery_dropped: u64,
    #[serde(rename = "delivery.dropped.queue_full")]
    pub delivery_queue_full: Option<u64>,
    #[serde(rename = "delivery.dropped.qos0_msg")]
    pub delivery_qos0: Option<u64>,
    #[serde(rename = "delivery.dropped.expired")]
    pub delivery_expired: Option<u64>,
    #[serde(rename = "delivery.dropped.no_local")]
    pub delivery_no_local: Option<u64>,
}

#[derive(Clone, Copy)]
enum AuthorizationSource {
    File,
    Http,
    Redis,
}

impl AuthorizationSource {
    fn as_wire(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Http => "http",
            Self::Redis => "redis",
        }
    }
}

impl EmqxProvisioning<'_> {
    const AUTH_CACHE_CAPACITY: usize = 2_048;
    const AUTH_CACHE_TTL: &str = "30s";
    const MAX_MAILBOX_SIZE: u32 = 8192;
    const READINESS_ATTEMPTS: usize = 61;
    const READINESS_DELAY: Duration = Duration::from_secs(1);

    pub async fn execute(&self) -> Result<()> {
        let client = Client::builder()
            .redirect(Policy::none())
            .connect_timeout(self.timeouts.connect)
            .read_timeout(self.timeouts.request)
            .build()
            .context("Configure EMQX API client")?;
        self.wait_ready(&client).await?;
        let management = &self.environment.management;
        let bearer = management.login(&client).await?;
        let api = Management {
            client,
            origin: &management.origin,
            bearer,
        };
        api.install_authenticator(self.authenticator()).await?;
        api.required(
            Method::PUT,
            "/authentication/settings",
            Some(&json!({"ignore_backend_failures": false, "node_cache": {"enable": false}})),
        )
        .await?;
        let redis = BrokerAcl::prepare(
            self.redis,
            &self.environment.redis_url,
            self.domain,
            self.backend_token,
            self.timeouts,
        )
        .await?;

        api.required(Method::PUT, "/authorization/settings", Some(&json!({
            "no_match": "deny", "deny_action": "ignore", "ignore_backend_failures": false,
            "cache": {"enable": true, "max_size": Self::AUTH_CACHE_CAPACITY, "ttl": Self::AUTH_CACHE_TTL, "excludes": []},
        }))).await?;
        api.required(
            Method::PUT,
            "/authorization/node_cache",
            Some(&json!({"enable": false})),
        )
        .await?;
        for source in [
            AuthorizationSource::File,
            AuthorizationSource::Http,
            AuthorizationSource::Redis,
        ] {
            api.optional(
                Method::DELETE,
                &format!("/authorization/sources/{}", source.as_wire()),
                None,
            )
            .await?;
        }
        api.source(AuthorizationSource::Redis, serde_json::to_value(redis)?)
            .await?;
        api.source(AuthorizationSource::Http, self.http_acl())
            .await?;
        api.required(
            Method::PUT,
            "/listeners/tcp:default",
            Some(&self.listener()),
        )
        .await?;
        api.required(
            Method::PUT,
            "/configs/global_zone",
            Some(&self.global_settings()),
        )
        .await?;
        api.configure("/mqtt/retainer", json!({"enable": false}))
            .await?;
        Ok(())
    }

    async fn wait_ready(&self, client: &Client) -> Result<()> {
        let path = "/api/v5/status";
        let url = format!("{}{path}", self.environment.management.origin);
        for _ in 0..Self::READINESS_ATTEMPTS {
            if Self::send(&Method::GET, path, client.get(&url))
                .await
                .is_ok_and(|response| {
                    response.status().as_u16() < 400
                        || matches!(
                            response.status(),
                            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
                        )
                })
            {
                return Ok(());
            }
            tokio::time::sleep(Self::READINESS_DELAY).await;
        }
        bail!("EMQX management API is unavailable")
    }

    async fn send(
        method: &Method,
        path: &str,
        request: RequestBuilder,
    ) -> reqwest::Result<Response> {
        tracing::info!(%method, %path, "Sending EMQX management request");
        let started = Instant::now();
        let result = request.send().await.map_err(reqwest::Error::without_url);
        let elapsed_ms = started.elapsed().as_millis() as u64;
        match &result {
            Ok(response) => {
                tracing::info!(%method, %path, status = response.status().as_u16(), elapsed_ms, "EMQX management response");
            }
            Err(error) => {
                tracing::warn!(%method, %path, elapsed_ms, %error, "EMQX management request failed");
            }
        }
        result
    }

    fn callback(&self, action: &str, body: Value) -> Value {
        let mut ssl = json!({"enable": false});
        if self.environment.secure_auth {
            ssl = json!({
                "enable": true,
                "cacertfile": "/etc/ssl/certs/ca-certificates.crt",
                "verify": "verify_peer",
                "versions": ["tlsv1.3", "tlsv1.2"],
            });
        }
        json!({
            "body": body,
            "connect_timeout": "3s",
            "enable": true,
            "enable_pipelining": 8,
            "headers": {"content-type": "application/json"},
            "method": "post",
            "pool_size": 8,
            "request_timeout": "5s",
            "ssl": ssl,
            "url": format!("{}?action={action}", self.environment.auth_endpoint),
        })
    }

    fn authenticator(&self) -> Value {
        let mut config = self.callback(MQTT_CONNECT_ACTION, json!({"token": "${username}"}));
        config["backend"] = "http".into();
        config["mechanism"] = "password_based".into();
        config["precondition"] = "is_jwt(username)".into();
        config["headers"][header::AUTHORIZATION.as_str()] =
            format!("Bearer {}", self.broker_secret).into();
        config
    }

    fn http_acl(&self) -> Value {
        self.callback(
            "${action}",
            json!({"token": "${username}", "topic": "${topic}"}),
        )
    }

    fn listener(&self) -> Value {
        let runtime = self.settings;
        json!({
            "acceptors": 16,
            "access_rules": ["allow all"],
            "bind": "0.0.0.0:1883",
            "bytes_rate": runtime.pu_mqtt_client_max_bytes_rate,
            "enable": true,
            "enable_authn": "quick_deny_anonymous",
            "id": "tcp:default",
            "max_conn_rate": runtime.pu_mqtt_max_client_connection_rate,
            "max_connections": runtime.pu_mqtt_max_clients,
            "messages_rate": runtime.pu_mqtt_client_max_messages_rate,
            "mountpoint": "",
            "proxy_protocol": false,
            "proxy_protocol_timeout": "3s",
            "running": true,
            "tcp_options": {
                "active_n": 100, "backlog": 1024, "buffer": "4KB",
                "high_watermark": "8MB", "keepalive": "none", "nodelay": true,
                "nolinger": false, "reuseaddr": true,
                "send_timeout": "15s", "send_timeout_close": true
            },
            "type": "tcp",
            "zone": "default",
        })
    }

    fn global_settings(&self) -> Value {
        let runtime = self.settings;
        json!({
            "durable_sessions": {
                "enable": false, "batch_size": 100, "checkpoint_interval": "15s",
                "message_retention_period": "1d",
                "shared_subs": {"checkpoint_interval": "15s", "realloc_interval": "100ms", "revocation_timeout": "10s"}
            },
            "flapping_detect": {"by_clientid": "none", "by_username": "none", "by_peerhost": "none"},
            "force_gc": {"enable": true, "bytes": "16MB", "count": 16_000},
            "force_shutdown": {
                "enable": true, "max_heap_size": "32MB", "max_mailbox_size": Self::MAX_MAILBOX_SIZE
            },
            "mqtt": {
                "max_clientid_len": runtime.pu_mqtt_max_client_id_len.max(23),
                "max_topic_alias": runtime.pu_mqtt_max_topic_alias,
                "max_qos_allowed": runtime.pu_mqtt_max_qos,
                "max_mqueue_len": runtime.pu_mqtt_max_len_message_queue,
                "max_topic_levels": runtime.pu_mqtt_max_topic_levels,
                "max_packet_size": format!("{}KB", runtime.pu_mqtt_max_payload_size),
                "session_expiry_interval": "2h",
                "max_subscriptions": "infinity",
                "exclusive_subscription": false,
                "use_username_as_clientid": false,
                "idle_timeout": "10s",
                "mqueue_store_qos0": false,
                "upgrade_qos": false,
                "mqueue_priorities": "disabled",
                "strict_mode": true,
                "shared_subscription": true,
                "server_keepalive": "disabled",
                "wildcard_subscription": true,
                "response_information": "",
                "shared_subscription_initial_sticky_pick": "random",
                "max_awaiting_rel": 100,
                "peer_cert_as_username": "disabled",
                "client_attrs_init": [],
                "retry_interval": "infinity",
                "retain_available": false,
                "message_expiry_interval": "infinity",
                "ignore_loop_deliver": false,
                "clientid_override": "hash('sha256', concat([username, ':', clientid]))",
                "peer_cert_as_clientid": "disabled",
                "mqueue_default_priority": "lowest",
                "max_inflight": 32,
                "keepalive_multiplier": 1.5,
                "shared_subscription_strategy": "round_robin",
                "keepalive_check_interval": "30s",
                "await_rel_timeout": "300s"
            }
        })
    }
}

impl EmqxManagement {
    const METRICS_TIMEOUT: Duration = Duration::from_secs(5);

    async fn login(&self, client: &Client) -> Result<String> {
        let path = "/api/v5/login";
        let request = client
            .post(format!("{}{path}", self.origin))
            .header(reqwest::header::ACCEPT, "*/*")
            .json(&json!({"username": self.username, "password": self.password}));
        let result: Login = EmqxProvisioning::send(&Method::POST, path, request)
            .await
            .context("Log in to EMQX")?
            .error_for_status()
            .map_err(reqwest::Error::without_url)
            .context("Authenticate EMQX management user")?
            .json()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Read EMQX management token")?;
        Ok(result.token)
    }

    pub(crate) async fn observe(&self) -> Result<Management<'_>> {
        let client = Client::builder()
            .redirect(Policy::none())
            .timeout(Self::METRICS_TIMEOUT)
            .build()?;
        let bearer = self.login(&client).await?;
        Ok(Management {
            client,
            origin: &self.origin,
            bearer,
        })
    }
}

impl Management<'_> {
    async fn install_authenticator(&self, body: Value) -> Result<()> {
        const PATH: &str = "/api/v5/authentication";
        const AUTHENTICATOR_ID: &str = "password_based:http";
        let chain: Vec<Authenticator> = EmqxProvisioning::send(
            &Method::GET,
            PATH,
            self.client
                .get(format!("{}{PATH}", self.origin))
                .bearer_auth(&self.bearer),
        )
        .await
        .context("Read EMQX authentication chain")?
        .error_for_status()
        .map_err(reqwest::Error::without_url)?
        .json()
        .await
        .map_err(reqwest::Error::without_url)?;
        ensure!(
            chain
                .iter()
                .all(|authenticator| authenticator.id == AUTHENTICATOR_ID),
            "EMQX has an unsupported global authenticator"
        );
        if chain.is_empty() {
            self.required(Method::POST, "/authentication", Some(&body))
                .await
        } else {
            self.required(
                Method::PUT,
                "/authentication/password_based%3Ahttp",
                Some(&body),
            )
            .await
        }
    }

    pub(crate) async fn counters(&self) -> Result<BrokerCounters> {
        self.client
            .get(format!("{}/api/v5/metrics?aggregate=true", self.origin))
            .bearer_auth(&self.bearer)
            .send()
            .await
            .and_then(Response::error_for_status)
            .map_err(reqwest::Error::without_url)
            .context("Read EMQX broker counters")?
            .json()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Decode EMQX broker counters")
    }

    async fn source(&self, kind: AuthorizationSource, mut body: Value) -> Result<()> {
        tracing::info!(
            source = kind.as_wire(),
            "Installing EMQX authorization source"
        );
        body["type"] = kind.as_wire().into();
        self.required(Method::POST, "/authorization/sources", Some(&body))
            .await
    }

    async fn required(&self, method: Method, path: &str, body: Option<&Value>) -> Result<()> {
        let status = self.request(method, path, body).await?;
        ensure!(status.is_success(), "EMQX API {path} returned {status}");
        Ok(())
    }

    async fn optional(&self, method: Method, path: &str, body: Option<&Value>) -> Result<()> {
        let status = self.request(method, path, body).await?;
        ensure!(
            status.is_success() || status == StatusCode::NOT_FOUND,
            "EMQX API {path} returned {status}"
        );
        Ok(())
    }

    async fn configure(&self, path: &str, body: Value) -> Result<()> {
        let status = self.request(Method::PUT, path, Some(&body)).await?;
        if status.is_client_error() {
            tracing::warn!(%path, status = status.as_u16(), "EMQX rejected broker settings");
        }
        ensure!(
            !status.is_server_error(),
            "EMQX API {path} returned {status}"
        );
        Ok(())
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<StatusCode> {
        let path = format!("/api/v5{path}");
        let mut request = self
            .client
            .request(method.clone(), format!("{}{path}", self.origin))
            .bearer_auth(&self.bearer)
            .header(reqwest::header::ACCEPT, "*/*")
            .header(reqwest::header::CONTENT_TYPE, "application/json");
        if let Some(body) = body {
            request = request.json(body);
        }
        Ok(EmqxProvisioning::send(&method, &path, request)
            .await
            .with_context(|| format!("Call EMQX API {path}"))?
            .status())
    }
}

impl BrokerCounters {
    pub(crate) fn difference(self, before: Self) -> Option<Self> {
        let drop_reason = |current: Option<u64>, previous: Option<u64>| {
            current
                .zip(previous)
                .and_then(|(current, previous)| current.checked_sub(previous))
        };
        Some(Self {
            received: self.received.checked_sub(before.received)?,
            published: self.published.checked_sub(before.published)?,
            sent: self.sent.checked_sub(before.sent)?,
            quota_exceeded: self.quota_exceeded.checked_sub(before.quota_exceeded)?,
            no_subscriber: self.no_subscriber.checked_sub(before.no_subscriber)?,
            publish_denied: self.publish_denied.checked_sub(before.publish_denied)?,
            delivery_dropped: self.delivery_dropped.checked_sub(before.delivery_dropped)?,
            delivery_queue_full: drop_reason(self.delivery_queue_full, before.delivery_queue_full),
            delivery_qos0: drop_reason(self.delivery_qos0, before.delivery_qos0),
            delivery_expired: drop_reason(self.delivery_expired, before.delivery_expired),
            delivery_no_local: drop_reason(self.delivery_no_local, before.delivery_no_local),
        })
    }
}
