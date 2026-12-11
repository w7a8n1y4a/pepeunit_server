use std::{cmp::Reverse, collections::BTreeMap};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use reqwest::Client;
use serde::Deserialize;

use super::loki::Loki;
use crate::entities::instances::dashboard::{
    DashboardLogEntry, DashboardLogGroup, DashboardLogSource, DashboardLogs,
};
use crate::use_cases::instances::{
    InstanceHttpRuntime,
    monitoring::dashboard::{DashboardLogFilter, DashboardLogsSource},
};

const STRUCTURED_LOG: &str = r#"
    | json pu_level="level", pu_message="message", pu_logger="logger", pu_traceback="traceback"
    | regexp "^(?P<pu_level>DEBUG|INFO|WARNING|ERROR|CRITICAL) - [^ ]+ - (?P<pu_logger>[^ ]+) - (?P<pu_message>.*)$"
    | drop __error__, __error_details__"#;
const NORMALIZED_GROUP: &str = r#"
    | label_format pu_level="{{.pu_level | upper}}", pu_logger="{{.pu_logger}}", pu_traceback="{{.pu_traceback}}""#;

#[derive(Deserialize)]
struct QueryReply<T> {
    status: String,
    data: QueryData<T>,
}

#[derive(Deserialize)]
struct QueryData<T> {
    result: Vec<T>,
}

#[derive(Deserialize)]
struct LogStream {
    stream: BTreeMap<String, String>,
    values: Vec<(String, String)>,
}

#[derive(Deserialize)]
struct CountSample {
    metric: BTreeMap<String, String>,
    value: (f64, String),
}

#[derive(Default, Deserialize)]
struct LogLine {
    level: Option<String>,
    message: Option<String>,
    logger: Option<String>,
    traceback: Option<String>,
}

impl<R: InstanceHttpRuntime> DashboardLogsSource for Loki<R> {
    async fn logs(&self, filter: DashboardLogFilter, end: DateTime<Utc>) -> Result<DashboardLogs> {
        let client = super::client(&self.runtime).await?;
        let selector = LogSelector::new(&filter)?;
        let rows = self.entries(&client, &selector, &filter, end);
        let (entries, groups, aggregation_available) = if filter.source
            == DashboardLogSource::Backend
        {
            let (entries, groups) =
                tokio::join!(rows, self.groups(&client, &selector, &filter, end));
            let entries = entries?;
            match groups {
                Ok(groups) => (entries, groups, true),
                Err(error) => {
                    tracing::warn!(%error, "Cannot aggregate backend logs for instance dashboard");
                    (entries, Vec::new(), false)
                }
            }
        } else {
            (rows.await?, Vec::new(), false)
        };
        let truncated = entries.len() == DashboardLogFilter::ENTRY_LIMIT;
        Ok(DashboardLogs {
            entries,
            groups,
            truncated,
            aggregation_available,
        })
    }
}

struct LogSelector {
    base: String,
    level: Option<&'static str>,
}

impl LogSelector {
    fn new(filter: &DashboardLogFilter) -> Result<Self> {
        let mut base = match filter.source {
            DashboardLogSource::Backend => r#"{app="backend"}"#.to_owned(),
            DashboardLogSource::Docker => match &filter.container {
                Some(container) => format!(
                    r#"{{pepeunit_stack="true", job={}}}"#,
                    serde_json::to_string(container)?,
                ),
                None => r#"{pepeunit_stack="true", job=~".+"}"#.to_owned(),
            },
        };
        if let Some(search) = &filter.search {
            base.push_str(" |= ");
            base.push_str(&serde_json::to_string(search)?);
        }
        Ok(Self {
            base,
            level: filter.level.map(|level| level.label()),
        })
    }

    fn lines(&self) -> String {
        match self.level {
            Some(level) => format!(r#"{}{STRUCTURED_LOG} | pu_level=~"(?i){level}""#, self.base),
            None => self.base.clone(),
        }
    }

    fn groups(&self, window_seconds: i64) -> String {
        let limit = DashboardLogFilter::GROUP_LIMIT;
        let level = self.level.unwrap_or("ERROR|CRITICAL");
        format!(
            r#"topk({limit}, sum by (pu_message, pu_level, pu_logger, pu_traceback) (count_over_time({}{STRUCTURED_LOG} | pu_message!="" | pu_level=~"(?i){level}" {NORMALIZED_GROUP} [{window_seconds}s])))"#,
            self.base,
        )
    }
}

impl<R> Loki<R> {
    async fn entries(
        &self,
        client: &Client,
        selector: &LogSelector,
        filter: &DashboardLogFilter,
        end: DateTime<Utc>,
    ) -> Result<Vec<DashboardLogEntry>> {
        let base = self.base_url.trim_end_matches('/');
        let start = end - filter.window.duration();
        let limit = DashboardLogFilter::ENTRY_LIMIT;
        let start = start
            .timestamp_nanos_opt()
            .context("Invalid dashboard log start")?;
        let end = end
            .timestamp_nanos_opt()
            .context("Invalid dashboard log end")?;
        let reply: QueryReply<LogStream> = client
            .get(format!("{base}/loki/api/v1/query_range"))
            .query(&[
                ("query", selector.lines()),
                ("start", start.to_string()),
                ("end", end.to_string()),
                ("limit", limit.to_string()),
                ("direction", "backward".to_owned()),
            ])
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Query instance logs from Loki")?
            .error_for_status()
            .map_err(reqwest::Error::without_url)?
            .json()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Decode instance log streams")?;
        ensure!(reply.status == "success", "Loki log query failed");
        let mut entries = Vec::new();
        for stream in reply.data.result {
            let container = stream
                .stream
                .get("container")
                .or_else(|| stream.stream.get("job"))
                .map_or_else(String::new, |name| {
                    clipped(name, DashboardLogFilter::CONTAINER_LIMIT)
                });
            for (timestamp, line) in stream.values {
                let timestamp = DateTime::from_timestamp_nanos(
                    timestamp.parse().context("Invalid Loki log timestamp")?,
                );
                let parsed = LogLine::parse(&line);
                entries.push(DashboardLogEntry {
                    timestamp,
                    container: container.clone(),
                    level: parsed.level.as_deref().map(|value| clipped(value, 16)),
                    message: clipped(parsed.message.as_deref().unwrap_or(&line), 2_000),
                    logger: parsed.logger.as_deref().map(|value| clipped(value, 128)),
                    traceback: parsed
                        .traceback
                        .as_deref()
                        .map(|value| clipped(value, 4_000)),
                });
            }
        }
        entries.sort_by_key(|entry| Reverse(entry.timestamp));
        entries.truncate(limit);
        Ok(entries)
    }

    async fn groups(
        &self,
        client: &Client,
        selector: &LogSelector,
        filter: &DashboardLogFilter,
        end: DateTime<Utc>,
    ) -> Result<Vec<DashboardLogGroup>> {
        let base = self.base_url.trim_end_matches('/');
        let end = end
            .timestamp_nanos_opt()
            .context("Invalid dashboard log end")?;
        let reply: QueryReply<CountSample> = client
            .get(format!("{base}/loki/api/v1/query"))
            .query(&[
                (
                    "query",
                    selector.groups(filter.window.duration().num_seconds()),
                ),
                ("time", end.to_string()),
            ])
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Group backend logs in Loki")?
            .error_for_status()
            .map_err(reqwest::Error::without_url)?
            .json()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Decode backend log groups")?;
        ensure!(reply.status == "success", "Loki log aggregation failed");
        let mut groups = Vec::new();
        for sample in reply.data.result {
            let count = sample
                .value
                .1
                .parse::<f64>()
                .context("Invalid Loki log count")?;
            ensure!(count.is_finite() && count >= 0.0, "Invalid Loki log count");
            let labels = &sample.metric;
            groups.push(DashboardLogGroup {
                level: labels
                    .get("pu_level")
                    .filter(|value| !value.is_empty())
                    .map(|value| clipped(value, 16)),
                message: labels
                    .get("pu_message")
                    .map_or_else(String::new, |value| clipped(value, 2_000)),
                count: count as u64,
                logger: labels
                    .get("pu_logger")
                    .filter(|value| !value.is_empty())
                    .map(|value| clipped(value, 128)),
                traceback: labels
                    .get("pu_traceback")
                    .filter(|value| !value.is_empty())
                    .map(|value| clipped(value, 4_000)),
            });
        }
        groups.sort_by_key(|group| Reverse(group.count));
        groups.truncate(DashboardLogFilter::GROUP_LIMIT);
        Ok(groups)
    }
}

impl LogLine {
    fn parse(line: &str) -> Self {
        if let Ok(parsed) = serde_json::from_str(line) {
            return parsed;
        }
        let mut fields = line.splitn(4, " - ");
        match (fields.next(), fields.next(), fields.next(), fields.next()) {
            (
                Some(level @ ("DEBUG" | "INFO" | "WARNING" | "ERROR" | "CRITICAL")),
                Some(time),
                Some(logger),
                Some(message),
            ) if DateTime::parse_from_rfc3339(time).is_ok() => Self {
                level: Some(level.to_owned()),
                message: Some(message.to_owned()),
                logger: Some(logger.to_owned()),
                traceback: None,
            },
            _ => Self::default(),
        }
    }
}

fn clipped(text: &str, limit: usize) -> String {
    match text.char_indices().nth(limit) {
        Some((offset, _)) => format!("{}…", &text[..offset]),
        None => text.to_owned(),
    }
}
