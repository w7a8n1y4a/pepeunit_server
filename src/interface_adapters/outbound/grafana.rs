use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::{Client, Method, Response, StatusCode, redirect::Policy};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::RwLock;

use crate::entities::identity::accounts::UserProfile;
use crate::use_cases::identity::registration::GrafanaOrganizations;
use crate::use_cases::instances::{HttpTimeouts, InstanceHttpRuntime};

#[derive(Clone)]
pub struct GrafanaEnvironment {
    pub url: String,
    pub datasource: String,
    pub health: String,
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

#[derive(Deserialize)]
struct Organization {
    id: Option<i64>,
    name: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreatedOrganization {
    org_id: Option<i64>,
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

impl<R: InstanceHttpRuntime> GrafanaOrganizations for GrafanaApi<R> {
    async fn ensure_organization(&self, user: &UserProfile) -> Result<String> {
        let session = self.session().await?;
        if let Some(id) = user.grafana_org_id.as_deref()
            && let Some(name) = session.org_name(id).await?
        {
            if name != user.hash_public_key {
                let path = GrafanaSession::org_path(id);
                session
                    .request(
                        Method::PUT,
                        &path,
                        Some(&json!({"name": user.hash_public_key})),
                        None,
                    )
                    .await?
                    .error_for_status()?;
            }
            session.ensure_member(id, user).await?;
            return Ok(id.to_owned());
        }
        let org = session.ensure_org(&user.hash_public_key).await?;
        session.ensure_member(&org, user).await?;
        session.ensure_datasource(&org).await?;
        Ok(org)
    }

    async fn delete_owned_organization(&self, user: &UserProfile) -> Result<()> {
        const MAIN_ORGANIZATION: &str = "1";
        let Some(org) = user
            .grafana_org_id
            .as_deref()
            .filter(|org| *org != MAIN_ORGANIZATION && !org.is_empty())
        else {
            return Ok(());
        };
        let session = self.session().await?;
        if session.org_name(org).await?.as_deref() != Some(user.hash_public_key.as_str()) {
            return Ok(());
        }
        let path = GrafanaSession::org_path(org);
        let response = session.request(Method::DELETE, &path, None, None).await?;
        if response.status() != StatusCode::NOT_FOUND {
            response.error_for_status()?;
        }
        Ok(())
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

    fn org_path(id: &str) -> String {
        format!("/api/orgs/{}", utf8_percent_encode(id, NON_ALPHANUMERIC))
    }

    async fn org_name(&self, id: &str) -> Result<Option<String>> {
        let response = self
            .request(Method::GET, &Self::org_path(id), None, None)
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Ok(response
            .error_for_status()?
            .json::<Organization>()
            .await?
            .name)
    }

    async fn find_org(&self, name: &str) -> Result<Option<i64>> {
        let path = format!(
            "/api/orgs/name/{}",
            utf8_percent_encode(name, NON_ALPHANUMERIC)
        );
        let response = self.request(Method::GET, &path, None, None).await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Ok(response
            .error_for_status()?
            .json::<Organization>()
            .await?
            .id)
    }

    async fn ensure_org(&self, name: &str) -> Result<String> {
        if let Some(id) = self.find_org(name).await? {
            return Ok(id.to_string());
        }
        let response = self
            .request(
                Method::POST,
                "/api/orgs",
                Some(&json!({"name": name})),
                None,
            )
            .await?;
        let id = if response.status() == StatusCode::CONFLICT {
            self.find_org(name)
                .await?
                .context("Recover existing Grafana organization")?
        } else {
            response
                .error_for_status()?
                .json::<CreatedOrganization>()
                .await?
                .org_id
                .context("Grafana response is missing the organization ID")?
        };
        Ok(id.to_string())
    }

    async fn ensure_member(&self, org: &str, user: &UserProfile) -> Result<()> {
        let account = user
            .login
            .as_ref()
            .filter(|name| !name.is_empty())
            .cloned()
            .unwrap_or_else(|| user.uuid.to_string());
        let password = Self::organization_password()?;
        let response = self
            .request(
                Method::POST,
                "/api/admin/users",
                Some(&json!({
                    "name": account, "email": account, "login": account, "password": password
                })),
                None,
            )
            .await?;
        if response.status() != StatusCode::PRECONDITION_FAILED {
            response.error_for_status()?;
        }
        let membership = format!("{}/users", Self::org_path(org));
        let response = self
            .request(
                Method::POST,
                &membership,
                Some(&json!({
                    "loginOrEmail": account, "role": "Editor"
                })),
                None,
            )
            .await?;
        if response.status() != StatusCode::CONFLICT {
            response.error_for_status()?;
        }
        Ok(())
    }

    async fn ensure_datasource(&self, org: &str) -> Result<()> {
        let response = self
            .request(
                Method::POST,
                "/api/datasources",
                Some(&json!({
                    "name": "InfinityAPI",
                    "type": "yesoreyeram-infinity-datasource",
                    "access": "proxy",
                    "url": self.environment.datasource,
                    "jsonData": {
                        "auth_method": null,
                        "customHealthCheckEnabled": true,
                        "customHealthCheckUrl": self.environment.health,
                    },
                })),
                Some(org),
            )
            .await?;
        if response.status() != StatusCode::CONFLICT {
            response.error_for_status()?;
        }
        Ok(())
    }

    fn organization_password() -> Result<String> {
        const PASSWORD_LENGTH: usize = 16;
        const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        let mut password = String::with_capacity(PASSWORD_LENGTH);
        let mut bytes = [0; PASSWORD_LENGTH];
        let limit = 256 / CHARS.len() * CHARS.len();
        while password.len() < PASSWORD_LENGTH {
            openssl::rand::rand_bytes(&mut bytes).context("Generate Grafana account password")?;
            for byte in bytes
                .into_iter()
                .map(usize::from)
                .filter(|byte| *byte < limit)
            {
                password.push(char::from(CHARS[byte % CHARS.len()]));
                if password.len() == PASSWORD_LENGTH {
                    break;
                }
            }
        }
        Ok(password)
    }
}
mod dashboards;
