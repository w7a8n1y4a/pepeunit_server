use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use reqwest::{Client, Method, Response, redirect::Policy};
use serde_json::{Value, json};
use tokio::sync::RwLock;

use crate::use_cases::instances::{HttpTimeouts, InstanceHttpRuntime};

#[derive(Clone)]
pub struct GrafanaEnvironment {
    pub url: String,
    pub admin: String,
    pub password: String,
}

#[derive(Clone)]
pub struct GrafanaApi<R> {
    environment: Arc<GrafanaEnvironment>,
    runtime: R,
    client: Arc<RwLock<Option<(HttpTimeouts, Client)>>>,
}

pub struct GrafanaSession {
    environment: Arc<GrafanaEnvironment>,
    client: Client,
}

impl<R: InstanceHttpRuntime> GrafanaApi<R> {
    pub fn new(environment: GrafanaEnvironment, runtime: R) -> Self {
        Self {
            environment: Arc::new(environment),
            runtime,
            client: Arc::new(RwLock::new(None)),
        }
    }

    pub async fn session(&self) -> Result<GrafanaSession> {
        let timeouts = self.runtime.http_timeouts().await?;
        let present = self
            .client
            .read()
            .await
            .as_ref()
            .filter(|(active, _)| *active == timeouts)
            .map(|(_, client)| client.clone());
        let client = if let Some(client) = present {
            client
        } else {
            let client = Client::builder()
                .redirect(Policy::none())
                .connect_timeout(timeouts.connect)
                .timeout(timeouts.request)
                .build()
                .context("Configure Grafana HTTP client")?;
            self.client
                .write()
                .await
                .replace((timeouts, client.clone()));
            client
        };
        Ok(GrafanaSession {
            environment: self.environment.clone(),
            client,
        })
    }

    pub async fn configure_admin_dashboards(&self) -> Result<()> {
        const ADMIN_ORGANIZATION: &str = "1";
        const RETRY_DELAY: Duration = Duration::from_secs(10);
        const RETRIES: usize = 3;
        let mut pending = vec!["all-docker-logs", "backend-aggregated-logs"];
        let permissions = json!({"items": [{"role": "Admin", "permission": 4}]});
        let config = self.session().await?;
        for attempt in 1..=RETRIES {
            let mut failed = Vec::new();
            for dashboard in pending {
                let url = format!("/api/dashboards/uid/{dashboard}/permissions");
                let result = async {
                    config
                        .request(Method::GET, &url, None, Some(ADMIN_ORGANIZATION))
                        .await?
                        .error_for_status()?;
                    config
                        .request(
                            Method::POST,
                            &url,
                            Some(&permissions),
                            Some(ADMIN_ORGANIZATION),
                        )
                        .await?
                        .error_for_status()?;
                    Ok::<_, anyhow::Error>(())
                }
                .await;
                if let Err(error) = result {
                    tracing::warn!(dashboard, %error, "Cannot configure Grafana dashboard permissions");
                    failed.push(dashboard);
                }
            }
            if failed.is_empty() {
                return Ok(());
            }
            pending = failed;
            if attempt < RETRIES {
                tokio::time::sleep(RETRY_DELAY).await;
            }
        }
        bail!("Grafana administrator dashboard permission requests failed")
    }
}

impl GrafanaSession {
    const RETRIES: usize = 3;
    const RETRY_DELAY: Duration = Duration::from_secs(1);

    pub async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        org: Option<&str>,
    ) -> Result<Response> {
        for attempt in 1..=Self::RETRIES {
            let request = self
                .client
                .request(method.clone(), format!("{}{}", self.environment.url, path))
                .basic_auth(&self.environment.admin, Some(&self.environment.password))
                .header(reqwest::header::CONTENT_TYPE, "application/json");
            let request = if let Some(org) = org {
                request.header("X-Grafana-Org-Id", org)
            } else {
                request
            };
            let request = if let Some(body) = body {
                request.json(body)
            } else {
                request
            };
            match request.send().await {
                Ok(response) => return Ok(response),
                Err(error) if error.is_connect() && attempt < Self::RETRIES => {
                    tokio::time::sleep(Self::RETRY_DELAY).await
                }
                Err(error) => return Err(error).context("Call Grafana"),
            }
        }
        bail!("Grafana request retries exhausted")
    }
}
