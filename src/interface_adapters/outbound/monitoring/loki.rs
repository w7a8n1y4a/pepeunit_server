use std::cmp::Reverse;

use anyhow::{Context, Result};
use serde::Deserialize;

use crate::entities::notifications::activity::BackendErrorGroup;
use crate::use_cases::{instances::InstanceHttpRuntime, notifications::reports::BackendErrorLogs};

pub struct Loki<R> {
    pub base_url: String,
    pub runtime: R,
}

#[derive(Deserialize)]
struct QueryReply {
    status: Status,
    data: QueryData,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Status {
    Success,
}

#[derive(Deserialize)]
struct QueryData {
    result: Vec<ErrorSample>,
}

#[derive(Deserialize)]
struct ErrorSample {
    metric: ErrorMetric,
    value: (f64, String),
}

#[derive(Deserialize)]
struct ErrorMetric {
    message: String,
}

impl<R: InstanceHttpRuntime> BackendErrorLogs for Loki<R> {
    async fn error_groups(&self, limit: usize) -> Result<Vec<BackendErrorGroup>> {
        const SELECTOR: &str = r#"{app="backend"} | json | level=~"ERROR|CRITICAL""#;
        const TEXT_LIMIT: usize = 80;
        let url = format!("{}/loki/api/v1/query", self.base_url.trim_end_matches('/'));
        let query = format!("topk({limit}, sum by (message) (count_over_time({SELECTOR} [24h])))");
        let client = super::client(&self.runtime).await?;
        let reply: QueryReply = client
            .get(url)
            .query(&[("query", query)])
            .send()
            .await
            .context("Query backend errors from Loki")?
            .error_for_status()?
            .json()
            .await
            .context("Decode Loki error groups")?;
        let Status::Success = reply.status;
        let mut groups = reply
            .data
            .result
            .into_iter()
            .map(|sample| {
                let number = sample
                    .value
                    .1
                    .parse::<f64>()
                    .context("Invalid Loki error count")?;
                anyhow::ensure!(number.is_finite(), "Invalid Loki error count");
                let mut message = sample
                    .metric
                    .message
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ");
                if let Some((offset, _)) = message.char_indices().nth(TEXT_LIMIT) {
                    let cutoff = message[..offset]
                        .char_indices()
                        .next_back()
                        .map_or(0, |(index, _)| index);
                    message.truncate(cutoff);
                    message.push('…');
                }
                Ok(BackendErrorGroup {
                    count: number as i64,
                    message,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        groups.sort_by_key(|group| Reverse(group.count));
        groups.truncate(limit);
        Ok(groups)
    }
}
