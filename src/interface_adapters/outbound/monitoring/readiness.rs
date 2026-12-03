use std::time::Duration;

use anyhow::{Context, Result};
use reqwest::Client;

pub(crate) struct ApiReadiness {
    client: Client,
    url: String,
}

impl ApiReadiness {
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

    pub(crate) fn new(base_url: &str) -> Result<Self> {
        let client = Client::builder()
            .timeout(Self::REQUEST_TIMEOUT)
            .build()
            .context("Configure API readiness client")?;
        Ok(Self {
            client,
            url: format!("{base_url}/instances/current"),
        })
    }

    pub(crate) async fn is_ready(&self) -> bool {
        self.client
            .get(&self.url)
            .send()
            .await
            .is_ok_and(|response| response.status().is_success())
    }
}
