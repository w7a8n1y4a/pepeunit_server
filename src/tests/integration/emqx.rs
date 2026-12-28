use std::io::{Read, Seek};

use anyhow::Result;
use axum::{
    Json, Router,
    http::{Method, StatusCode, Uri},
};
use serde_json::json;
use tokio::net::TcpListener;

use super::TestDatabase;
use crate::interface_adapters::outbound::emqx::{
    EmqxEnvironment, EmqxManagement, EmqxProvisioning,
};
use crate::use_cases::instances::{InstanceHttpRuntime, PublicationStore};

async fn emqx_configuration_logs_one_safe_summary_per_attempt() -> Result<()> {
    let database = TestDatabase::new().await?;
    let publication = database.store.instance_settings().await?;
    let timeouts = database.store.http_timeouts().await?;
    const SUCCESS: &str = "EMQX configuration completed successfully";
    for (reject, level, summary, detail) in [
        (None, "INFO", SUCCESS, "requests=15"),
        (
            Some(("/api/v5/configs/global_zone", StatusCode::NOT_FOUND)),
            "ERROR",
            "EMQX configuration failed",
            "PUT /api/v5/configs/global_zone returned 404",
        ),
        (
            Some(("/api/v5/mqtt/retainer", StatusCode::BAD_REQUEST)),
            "WARN",
            "EMQX configuration completed with warnings",
            "PUT /api/v5/mqtt/retainer returned 400",
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let origin = format!("http://{}", listener.local_addr()?);
        let (deleted, mut observed) = tokio::sync::mpsc::unbounded_channel();
        let router = Router::new().fallback(move |method: Method, uri: Uri| {
            let deleted = deleted.clone();
            async move {
                let (status, body) = match (method.as_str(), uri.path(), reject) {
                    ("POST", "/api/v5/login", _) => {
                        (StatusCode::OK, json!({"token":"secret-bearer"}))
                    }
                    ("GET", "/api/v5/authentication", _) => (StatusCode::OK, json!([])),
                    ("DELETE", "/api/v5/authorization/sources/file", _) => {
                        deleted.send(()).unwrap();
                        (StatusCode::NOT_FOUND, json!({}))
                    }
                    ("PUT", path, Some((target, status))) if path == target => {
                        (status, json!({"message":"secret-response"}))
                    }
                    _ => (StatusCode::OK, json!({})),
                };
                (status, Json(body))
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        let environment = EmqxEnvironment {
            management: EmqxManagement {
                origin,
                username: "admin".into(),
                password: "secret-password".into(),
            },
            auth_endpoint: "http://backend:5000/api/v1/mqtt".into(),
            secure_auth: false,
            redis_url: database.redis.clone(),
        };
        let mut output = tempfile::tempfile()?;
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_target(false)
            .with_writer(output.try_clone()?)
            .finish();
        let result = {
            let _guard = tracing::subscriber::set_default(subscriber);
            EmqxProvisioning {
                environment: &environment,
                domain: TestDatabase::DOMAIN,
                redis: &database.redis,
                backend_token: "secret-backend",
                broker_secret: "secret-broker",
                settings: &publication.settings,
                timeouts,
            }
            .execute()
            .await
        };
        server.abort();
        assert!(observed.try_recv().is_ok());
        assert_eq!(result.is_err(), level == "ERROR");
        output.rewind()?;
        let mut log = String::new();
        output.read_to_string(&mut log)?;
        assert!(!log.contains("secret-"));
        assert_eq!(log.lines().count(), 1, "{log}");
        assert!(
            log.contains(level) && log.contains(summary) && log.contains(detail),
            "{log}"
        );
        assert_eq!(log.contains(SUCCESS), reject.is_none());
    }
    Ok(())
}

cases! {
    async emqx_configuration_logs_one_safe_summary_per_attempt,
}
