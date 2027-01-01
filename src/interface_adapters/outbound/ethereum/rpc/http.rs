use std::{collections::HashMap, time::Duration};

use anyhow::{Context, Result, ensure};
use reqwest::{Client, redirect::Policy};
use serde_json::{Value, json};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep_until},
};

use super::Transport;
use crate::entities::ethereum::rpc_host;

pub struct Http {
    client: Client,
    next: Mutex<HashMap<String, Instant>>,
}

impl Http {
    const RESPONSE_LIMIT: usize = 16 * 1024 * 1024;
    const SPACING: Duration = Duration::from_millis(500);

    pub(super) fn new() -> Result<Self> {
        Ok(Self {
            client: Client::builder()
                .redirect(Policy::none())
                .user_agent(concat!("Pepeunit/", env!("CARGO_PKG_VERSION")))
                .timeout(Duration::from_secs(12))
                .connect_timeout(Duration::from_secs(8))
                .build()?,
            next: Mutex::new(HashMap::new()),
        })
    }
}

impl Transport for Http {
    async fn send(&self, url: &str, method: &str, params: Value) -> Result<Vec<u8>> {
        let host = rpc_host(url).context("Invalid Ethereum RPC host")?;
        let due = {
            let mut next = self.next.lock().await;
            let now = Instant::now();
            next.retain(|_, deadline| *deadline > now);
            let due = next.get(&host).copied().unwrap_or(now);
            next.insert(host, due + Self::SPACING);
            due
        };
        sleep_until(due).await;
        let mut response = self
            .client
            .post(url)
            .json(&json!({"jsonrpc":"2.0", "id":1, "method":method, "params":params}))
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(reqwest::Error::without_url)?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?
        {
            ensure!(
                bytes.len() + chunk.len() <= Self::RESPONSE_LIMIT,
                "Ethereum reply exceeds limit"
            );
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}
