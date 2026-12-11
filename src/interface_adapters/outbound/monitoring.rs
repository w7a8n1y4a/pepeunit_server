mod dashboard_logs;
pub mod logporter;
pub mod loki;
pub mod prometheus;
pub(crate) mod readiness;

use anyhow::{Context, Result};
use reqwest::{Client, redirect::Policy};

use crate::use_cases::instances::InstanceHttpRuntime;

async fn client(runtime: &impl InstanceHttpRuntime) -> Result<Client> {
    let timeouts = runtime.http_timeouts().await?;
    Client::builder()
        .connect_timeout(timeouts.connect)
        .read_timeout(timeouts.request)
        .redirect(Policy::none())
        .build()
        .context("Configure monitoring HTTP client")
}
