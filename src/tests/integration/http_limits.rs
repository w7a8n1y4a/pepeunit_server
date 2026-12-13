use std::{convert::Infallible, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::Result;
use axum::{
    Router,
    body::Bytes,
    response::sse::{Event, Sse},
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use futures_util::{StreamExt, stream};
use ipnet::IpNet;
use reqwest::{Client, Method, RequestBuilder, StatusCode};
use tokio::{net::TcpListener, task::JoinHandle};
use uuid::Uuid;

use crate::entities::{
    identity::AgentType,
    instances::http_limits::{HttpLimitMode, HttpLimits},
    shared::error_code::ErrorCode,
};
use crate::interface_adapters::inbound::{
    http::{metrics, rate_limit},
    mqtt::metrics::MqttMetrics,
};
use crate::use_cases::{
    errors::Fault,
    identity::{AgentClaims, AgentTokens},
};

struct TestServer {
    address: SocketAddr,
    client: Client,
    task: JoinHandle<std::io::Result<()>>,
}

struct Tokens;

impl AgentTokens for Tokens {
    fn verify(&self, token: &str, _: DateTime<Utc>) -> Result<AgentClaims, Fault> {
        let uuid = match token {
            "user-first" | "user-renewed" => Uuid::from_u128(1),
            "other-user" => Uuid::from_u128(2),
            _ => {
                return Err(Fault::forbidden(
                    ErrorCode::AccessTokenInvalid,
                    "Unknown token",
                ));
            }
        };
        Ok(AgentClaims {
            kind: AgentType::User,
            uuid: Some(uuid),
            domain: None,
            expires_at: Some(i64::MAX),
        })
    }
}

impl TestServer {
    async fn start(settings: HttpLimits, proxy: Option<IpNet>) -> Result<Self> {
        let app = Router::new()
            .route(
                "/api/resource",
                get(|| async { "ok" }).post(|body: Bytes| async move { body.len().to_string() }),
            )
            .route("/api/auth/token", post(|| async { "ok" }))
            .route(
                "/api/notifications/stream",
                get(|| async {
                    Sse::new(
                        stream::once(async { Ok::<_, Infallible>(Event::default().data("ok")) })
                            .chain(stream::pending()),
                    )
                }),
            )
            .layer(axum::extract::DefaultBodyLimit::disable());
        let metrics = metrics::HttpMetrics::new(Arc::new(MqttMetrics::new("example.com")), None);
        let app = rate_limit::layer(
            app.merge(metrics.router()),
            "/api",
            proxy.into_iter().collect(),
            settings,
            Tokens,
        );
        let app = metrics.observe_router(app);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let task = tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
        });
        let client = Client::builder().timeout(Duration::from_secs(5)).build()?;
        Ok(Self {
            address,
            task,
            client,
        })
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.client
            .request(method, format!("http://{}{path}", self.address))
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn counts_the_verified_user_across_tokens_and_client_addresses() -> Result<()> {
    let server = TestServer::start(
        HttpLimits {
            pu_http_agent_rps: 1,
            pu_http_anonymous_rps: 1,
            ..HttpLimits::default()
        },
        Some("127.0.0.1/32".parse()?),
    )
    .await?;
    let get = |token, ip| {
        server
            .request(Method::GET, "/api/resource")
            .header("x-auth-token", token)
            .header("x-real-ip", ip)
    };
    assert_eq!(
        get("user-first", "192.0.2.1").send().await?.status(),
        StatusCode::OK
    );
    assert_eq!(
        get("user-renewed", "192.0.2.2").send().await?.status(),
        StatusCode::OK
    );
    let limited = get("user-renewed", "192.0.2.2").send().await?;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.headers()["retry-after"], "1");
    let body: serde_json::Value = limited.json().await?;
    assert_eq!(body["error_code"], ErrorCode::HttpRateLimit.number());
    assert_eq!(
        get("other-user", "192.0.2.1").send().await?.status(),
        StatusCode::OK
    );
    assert_eq!(
        get("bad-token", "192.0.2.1").send().await?.status(),
        StatusCode::OK
    );
    assert_eq!(
        get("other-bad-token", "192.0.2.1").send().await?.status(),
        StatusCode::OK
    );
    assert_eq!(
        get("other-bad-token", "192.0.2.1").send().await?.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        get("bad-token", "192.0.2.2").send().await?.status(),
        StatusCode::OK
    );
    Ok(())
}

async fn rejects_forwarded_addresses_from_untrusted_connections() -> Result<()> {
    let server = TestServer::start(
        HttpLimits {
            pu_http_limit_mode: HttpLimitMode::Enforce,
            pu_http_anonymous_rps: 1,
            ..HttpLimits::default()
        },
        None,
    )
    .await?;
    let get = |ip| {
        server
            .request(Method::GET, "/api/resource")
            .header("x-real-ip", ip)
    };
    assert_eq!(get("192.0.2.1").send().await?.status(), StatusCode::OK);
    assert_eq!(get("192.0.2.2").send().await?.status(), StatusCode::OK);
    assert_eq!(
        get("192.0.2.3").send().await?.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    Ok(())
}

async fn observes_rates_and_limits_chunked_bodies() -> Result<()> {
    let server = TestServer::start(
        HttpLimits {
            pu_http_limit_mode: HttpLimitMode::Observe,
            pu_http_anonymous_rps: 1,
            ..HttpLimits::default()
        },
        None,
    )
    .await?;
    for _ in 0..4 {
        let response = server.request(Method::GET, "/api/resource").send().await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[rate_limit::MODE_HEADER], "observe");
        response.bytes().await?;
    }
    let request = reqwest::Body::wrap_stream(stream::iter(
        (0..17).map(|_| Ok::<_, std::io::Error>(Bytes::from(vec![b'x'; 128 * 1024]))),
    ));
    let response = server
        .request(Method::POST, "/api/resource")
        .body(request)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body: serde_json::Value = response.json().await?;
    assert_eq!(body["error_code"], ErrorCode::HttpBodyTooLarge.number());
    let report = server.request(Method::GET, metrics::PATH).send().await?;
    assert_eq!(report.headers()[rate_limit::MODE_HEADER], "observe");
    let report = report.text().await?;
    assert!(report.contains(
        r#"pepeunit_http_limits_total{group="general",reason="ip",outcome="observed"} 2"#
    ));
    assert!(report.contains(
        r#"pepeunit_http_limits_total{group="general",reason="body_bytes",outcome="rejected"} 1"#
    ));
    Ok(())
}

async fn holds_sse_capacity_until_the_stream_is_closed() -> Result<()> {
    let server = TestServer::start(
        HttpLimits {
            pu_http_limit_mode: HttpLimitMode::Enforce,
            ..HttpLimits::default()
        },
        None,
    )
    .await?;
    let subscribe = |token| {
        server
            .request(Method::GET, "/api/notifications/stream")
            .header("x-auth-token", token)
    };
    let mut streams = Vec::new();
    for _ in 0..HttpLimits::SSE_MAX_PER_USER {
        let stream = subscribe("user-first").send().await?;
        assert_eq!(stream.status(), StatusCode::OK);
        streams.push(stream);
    }
    let limited = subscribe("user-renewed").send().await?;
    assert_eq!(limited.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        subscribe("other-user").send().await?.status(),
        StatusCode::OK
    );
    drop(streams.pop());
    let reopened = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if subscribe("user-first").send().await?.status() == StatusCode::OK {
                return Ok::<_, reqwest::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await?;
    reopened?;
    Ok(())
}

cases! {
    async counts_the_verified_user_across_tokens_and_client_addresses,
    async rejects_forwarded_addresses_from_untrusted_connections,
    async observes_rates_and_limits_chunked_bodies,
    async holds_sse_capacity_until_the_stream_is_closed,
}
