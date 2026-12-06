use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use arc_swap::ArcSwap;
use axum::http::StatusCode;
use reqwest::{Client, Url, redirect::Policy};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tokio::sync::Mutex;

use super::http_budget::HttpBudget;
use crate::entities::{
    federation::{CollectionStatus, PeerAddress},
    instances::CurrentInstance,
};
use crate::use_cases::{
    federation::collection::{
        CollectionFailure, FederationSettings, PeerCollection, PeerCollector,
    },
    instances::{HttpTimeouts, InstanceHttpRuntime, PublishedSnapshot},
};

pub struct PeerHttp<R> {
    runtime: R,
    local: Arc<ArcSwap<PublishedSnapshot>>,
    client: Mutex<Option<(HttpTimeouts, Client)>>,
    budget: HttpBudget,
}

#[derive(Clone, Copy)]
enum PeerPage {
    Addresses,
    Repositories,
}

impl PeerPage {
    fn endpoint(self) -> &'static str {
        match self {
            Self::Addresses => "urls",
            Self::Repositories => "repos",
        }
    }
}

impl<R: InstanceHttpRuntime> PeerHttp<R> {
    pub(crate) fn new(
        runtime: R,
        local: Arc<ArcSwap<PublishedSnapshot>>,
        budget: HttpBudget,
    ) -> Self {
        Self {
            runtime,
            local,
            client: Mutex::new(None),
            budget,
        }
    }

    async fn client(&self) -> Result<Client> {
        let timeouts = self.runtime.http_timeouts().await?;
        let mut cached = self.client.lock().await;
        if let Some((previous, client)) = &*cached
            && *previous == timeouts
        {
            return Ok(client.clone());
        }
        let client = Client::builder()
            .redirect(Policy::none())
            .connect_timeout(timeouts.connect)
            .read_timeout(timeouts.request)
            .timeout(timeouts.request)
            .build()
            .context("Build federation HTTP client")?;
        *cached = Some((timeouts, client.clone()));
        Ok(client)
    }

    async fn read(
        &self,
        client: &Client,
        url: &str,
        page: Option<(usize, i32)>,
        maximum: usize,
    ) -> Result<Value, CollectionFailure> {
        let endpoint = Url::parse(url).map_err(CollectionFailure::invalid)?;
        let wait = self.budget.deadline.min(Duration::from_secs(30));
        let _permit = self
            .budget
            .acquire(&endpoint, wait)
            .await
            .map_err(CollectionFailure::invalid)?;
        let mut request = client.get(endpoint);
        if let Some((offset, limit)) = page {
            request =
                request.query(&[("offset", offset.to_string()), ("limit", limit.to_string())]);
        }
        let mut response = request.send().await.map_err(CollectionFailure::transport)?;
        let status = response.status();
        if !status.is_success() {
            return Err(CollectionFailure {
                status: if matches!(
                    status,
                    StatusCode::FORBIDDEN | StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS
                ) {
                    CollectionStatus::Blocking
                } else {
                    CollectionStatus::Error
                },
                message: format!("HTTP {status} for peer URL {url}"),
            });
        }
        let mut content = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(CollectionFailure::transport)?
        {
            let size = content.len().saturating_add(chunk.len());
            if size > maximum {
                return Err(CollectionFailure::invalid(format!(
                    "Peer response {size} B exceeds the limit {maximum} B"
                )));
            }
            content.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&content).map_err(CollectionFailure::invalid)
    }

    async fn current(
        &self,
        client: &Client,
        url: &str,
        maximum: usize,
    ) -> Result<Map<String, Value>, CollectionFailure> {
        let mut document = self.read(client, url, None, maximum).await?;
        if let Some(fields) = document.as_object_mut() {
            let local = self.local.load();
            let Value::Object(defaults) =
                serde_json::to_value(&local.instance).map_err(CollectionFailure::invalid)?
            else {
                return Err(CollectionFailure::invalid(
                    "Invalid published instance state",
                ));
            };
            for (name, value) in defaults {
                if !matches!(name.as_str(), "state" | "metrics") {
                    fields.entry(name).or_insert(value);
                }
            }
        }
        let state: CurrentInstance =
            serde_json::from_value(document).map_err(CollectionFailure::invalid)?;
        Self::validate_state(&state).map_err(CollectionFailure::invalid)?;
        match serde_json::to_value(state).map_err(CollectionFailure::invalid)? {
            Value::Object(state) => Ok(state),
            _ => Err(CollectionFailure::invalid("Invalid peer state")),
        }
    }

    fn validate_state(instance: &CurrentInstance) -> Result<()> {
        let counts = instance.metrics;
        ensure!(
            [
                counts.user_count,
                counts.repo_count,
                counts.unit_count,
                counts.unit_io_count,
                counts.link_count
            ]
            .into_iter()
            .all(|count| count >= 0),
            "Peer state contains a negative resource count"
        );
        ensure!(
            instance
                .state
                .integration_tests_success_percentage
                .is_none_or(|percent| (0.0..=100.0).contains(&percent)),
            "Peer state contains an invalid integration test percentage"
        );
        Ok(())
    }

    async fn all_items<T: DeserializeOwned>(
        &self,
        client: &Client,
        base: &str,
        endpoint: PeerPage,
        settings: &FederationSettings,
    ) -> Result<Vec<T>, CollectionFailure> {
        let name = endpoint.endpoint();
        let url = format!("{base}/peers/{name}");
        let mut offset = 0;
        let mut items = Vec::new();
        for _ in 0..self.budget.maximum_pages {
            let value = self
                .read(
                    client,
                    &url,
                    Some((offset, settings.maximum_page)),
                    settings.maximum_bytes,
                )
                .await?;
            let count = value
                .get("total_count")
                .and_then(|value| value.as_i64().or_else(|| value.as_str()?.parse().ok()))
                .ok_or_else(|| CollectionFailure::invalid("Invalid peer page total_count"))?;
            let Some(Value::Array(page)) = value.get(name) else {
                return Err(CollectionFailure::invalid(format!(
                    "Invalid peer page {name}"
                )));
            };
            for (index, item) in page.iter().enumerate() {
                match serde_json::from_value(item.clone()) {
                    Ok(item) => items.push(item),
                    Err(error) => {
                        tracing::warn!(%url, offset = offset + index, %error, "Skip invalid peer page entry")
                    }
                }
            }
            offset += page.len();
            if page.is_empty() || i64::try_from(offset).unwrap_or(i64::MAX) >= count {
                return Ok(items);
            }
        }
        Err(CollectionFailure::invalid(
            "Peer listing exceeds the instance page limit",
        ))
    }
}

impl<R: InstanceHttpRuntime> PeerCollector for PeerHttp<R> {
    async fn collect(
        &self,
        url: &str,
        settings: &FederationSettings,
    ) -> Result<PeerCollection, CollectionFailure> {
        let start = Instant::now();
        let client = self.client().await.map_err(CollectionFailure::invalid)?;
        let base = PeerAddress::base(url).map_err(CollectionFailure::invalid)?;
        let (state, urls, repositories) = tokio::time::timeout(self.budget.deadline, async {
            tokio::try_join!(
                self.current(&client, url, settings.maximum_bytes),
                self.all_items(&client, base, PeerPage::Addresses, settings),
                self.all_items(&client, base, PeerPage::Repositories, settings),
            )
        })
        .await
        .map_err(CollectionFailure::invalid)??;
        let ping = (start.elapsed().as_secs_f64() * 1_000_000.0).round_ties_even() / 1_000.0;
        Ok(PeerCollection {
            state,
            ping,
            urls,
            repositories,
        })
    }
}

impl CollectionFailure {
    fn transport(error: reqwest::Error) -> Self {
        Self {
            status: if error.is_timeout() {
                CollectionStatus::Timeout
            } else {
                CollectionStatus::Error
            },
            message: error.to_string(),
        }
    }

    fn invalid(error: impl ToString) -> Self {
        Self {
            status: CollectionStatus::Error,
            message: error.to_string(),
        }
    }
}
