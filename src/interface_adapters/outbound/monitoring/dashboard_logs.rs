use std::{cmp::Reverse, collections::BTreeMap};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, TimeDelta, Utc};
use reqwest::Client;
use serde::Deserialize;

use super::loki::Loki;
use crate::entities::instances::dashboard::{
    DashboardLogEntry, DashboardLogGroup, DashboardLogSource, DashboardLogView, DashboardLogs,
};
use crate::use_cases::instances::{
    InstanceHttpRuntime,
    monitoring::dashboard::{DashboardLogFilter, DashboardLogsSource},
};

const STRUCTURED_LOG: &str = r#"
    | json pu_level="level", pu_message="message", pu_logger="logger", pu_traceback="traceback"
    | regexp "(?s)^(?P<pu_level>DEBUG|INFO|WARNING|WARN|ERROR|CRITICAL) - [^ ]+ - (?P<pu_logger>[^ ]+) - (?P<pu_message>.*)$"
    | drop __error__, __error_details__"#;
const NORMALIZED_GROUP: &str = r#"
    | label_format pu_level="{{.pu_level | upper}}", pu_logger="{{.pu_logger}}", pu_traceback="{{.pu_traceback}}""#;
const STACK_SELECTOR: &str = r#"{pepeunit_stack="true", job=~".+"}"#;
const LEGACY_JOBS: &[&str] = &[
    "backend",
    "clickhouse",
    "emqx",
    "frontend",
    "grafana",
    "logporter",
    "loki",
    "nginx",
    "postgres",
    "prometheus",
    "promtail",
    "redis",
];
const DISPLAY_MESSAGE: &str =
    r#" | label_format pu_message="{{if .pu_message}}{{.pu_message}}{{else}}{{__line__}}{{end}}""#;
const HAS_TRACEBACK: &str = r#" | pu_traceback!="" | drop pu_traceback, pu_message, pu_logger"#;
const MESSAGE_LIMIT: usize = 2_000;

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
struct LabelReply {
    status: String,
    #[serde(default)]
    data: Vec<String>,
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

#[derive(Clone, Copy, Default)]
enum ContainerScope {
    #[default]
    Marked,
    Legacy,
}

impl ContainerScope {
    fn selector(self) -> String {
        match self {
            Self::Marked => STACK_SELECTOR.to_owned(),
            Self::Legacy => format!(r#"{{pepeunit_stack="", job=~"{}"}}"#, LEGACY_JOBS.join("|")),
        }
    }

    fn marker(self, name: &str) -> &'static str {
        match self {
            Self::Legacy if LEGACY_JOBS.contains(&name) => "",
            _ => "true",
        }
    }
}

#[derive(Default)]
struct ContainerInventory {
    names: Vec<String>,
    scope: ContainerScope,
}

impl<R: InstanceHttpRuntime> DashboardLogsSource for Loki<R> {
    async fn logs(&self, filter: DashboardLogFilter, end: DateTime<Utc>) -> Result<DashboardLogs> {
        let client = super::client(&self.runtime).await?;
        let inventory = self.containers(&client, end);
        let (logs, inventory) = match filter.source {
            DashboardLogSource::Backend => tokio::join!(
                self.read_logs(&client, &filter, end, ContainerScope::Marked),
                inventory,
            ),
            DashboardLogSource::Docker => {
                let inventory = inventory.await;
                let scope = inventory
                    .as_ref()
                    .map(|inventory| inventory.scope)
                    .unwrap_or_default();
                let logs = self.read_logs(&client, &filter, end, scope).await;
                (logs, inventory)
            }
        };
        let mut logs = logs?;
        logs.containers = inventory
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "Cannot list log containers for instance dashboard");
                ContainerInventory::default()
            })
            .names;
        Ok(logs)
    }
}

impl<R> Loki<R> {
    async fn read_logs(
        &self,
        client: &Client,
        filter: &DashboardLogFilter,
        end: DateTime<Utc>,
        scope: ContainerScope,
    ) -> Result<DashboardLogs> {
        let selector = LogSelector::new(filter, scope)?;
        let grouped = filter.view == Some(DashboardLogView::Grouped);
        let legacy_groups = filter.view.is_none() && filter.source == DashboardLogSource::Backend;
        let query = if grouped {
            format!("{}{HAS_TRACEBACK}", selector.parsed_lines())
        } else {
            selector.lines()
        };
        let rows = self.entries(client, query, filter, end);
        let groups = async {
            if grouped || legacy_groups {
                return self
                    .groups(client, &selector, filter, end, legacy_groups)
                    .await
                    .map(Some);
            }
            Ok(None)
        };
        let (rows, groups) = tokio::join!(rows, groups);
        let (mut groups, aggregation_available) = match groups {
            Ok(Some(groups)) => (groups, true),
            Ok(None) => (Vec::new(), false),
            Err(error) => {
                tracing::warn!(%error, "Cannot aggregate logs for instance dashboard");
                (Vec::new(), false)
            }
        };
        let mut entries = if grouped {
            match rows {
                Ok(rows) => {
                    let mut traces = BTreeMap::new();
                    for row in rows {
                        if let Some(trace) = row.traceback {
                            traces.entry(row.message).or_insert(trace);
                        }
                    }
                    for group in &mut groups {
                        group.traceback = traces.remove(&group.message);
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "Cannot read representative traces for log groups");
                }
            }
            Vec::new()
        } else {
            rows?
        };
        let truncated = entries.len() > DashboardLogFilter::ENTRY_LIMIT
            || groups.len() > DashboardLogFilter::GROUP_LIMIT;
        entries.truncate(DashboardLogFilter::ENTRY_LIMIT);
        for entry in &mut entries {
            entry.message = clipped(&entry.message, MESSAGE_LIMIT);
        }
        if filter.view == Some(DashboardLogView::Full) {
            entries.reverse();
        }
        groups.truncate(DashboardLogFilter::GROUP_LIMIT);
        for group in &mut groups {
            group.message = clipped(&group.message, MESSAGE_LIMIT);
        }
        Ok(DashboardLogs {
            containers: Vec::new(),
            entries,
            groups,
            truncated,
            aggregation_available,
        })
    }
}

struct LogSelector {
    base: String,
    levels: String,
}

impl LogSelector {
    fn new(filter: &DashboardLogFilter, scope: ContainerScope) -> Result<Self> {
        let mut base = match filter.source {
            DashboardLogSource::Backend => r#"{app="backend"}"#.to_owned(),
            DashboardLogSource::Docker => match &filter.container {
                Some(container) => format!(
                    r#"{{pepeunit_stack="{}", job={}}}"#,
                    scope.marker(container),
                    serde_json::to_string(container)?,
                ),
                None => scope.selector(),
            },
        };
        if let Some(search) = &filter.search {
            base.push_str(" |= ");
            base.push_str(&serde_json::to_string(search)?);
        }
        Ok(Self {
            base,
            levels: filter
                .levels
                .iter()
                .map(|level| level.label())
                .collect::<Vec<_>>()
                .join("|"),
        })
    }

    fn lines(&self) -> String {
        if self.levels.is_empty() {
            return self.base.clone();
        }
        self.parsed_lines()
    }

    fn parsed_lines(&self) -> String {
        if self.levels.is_empty() {
            return format!("{}{STRUCTURED_LOG}", self.base);
        }
        format!(
            r#"{}{STRUCTURED_LOG} | pu_level=~"(?i){}""#,
            self.base, self.levels,
        )
    }

    fn groups(&self, window_seconds: i64, legacy: bool) -> String {
        if legacy {
            let limit = DashboardLogFilter::GROUP_LIMIT;
            let levels = if self.levels.is_empty() {
                "ERROR|CRITICAL"
            } else {
                &self.levels
            };
            return format!(
                r#"topk({limit}, sum by (pu_message, pu_level, pu_logger, pu_traceback) (count_over_time({}{STRUCTURED_LOG} | pu_message!="" | pu_level=~"(?i){levels}" {NORMALIZED_GROUP} [{window_seconds}s])))"#,
                self.base,
            );
        }
        let limit = DashboardLogFilter::GROUP_LIMIT + 1;
        let selector = self.parsed_lines();
        format!(
            "topk({limit}, sum by (pu_message) (count_over_time({selector}{DISPLAY_MESSAGE} [{window_seconds}s])))",
        )
    }
}

impl<R> Loki<R> {
    async fn containers(&self, client: &Client, end: DateTime<Utc>) -> Result<ContainerInventory> {
        let names = self
            .container_jobs(client, end, ContainerScope::Marked)
            .await?;
        if !names.is_empty() {
            return Ok(ContainerInventory {
                names,
                scope: ContainerScope::Marked,
            });
        }
        let scope = ContainerScope::Legacy;
        let mut names = self.container_jobs(client, end, scope).await?;
        names.retain(|name| LEGACY_JOBS.contains(&name.as_str()));
        Ok(
            if ["backend", "emqx", "promtail"]
                .iter()
                .all(|job| names.iter().any(|name| name == job))
            {
                ContainerInventory { names, scope }
            } else {
                ContainerInventory::default()
            },
        )
    }

    async fn container_jobs(
        &self,
        client: &Client,
        end: DateTime<Utc>,
        scope: ContainerScope,
    ) -> Result<Vec<String>> {
        const CONTAINER_LOOKBACK: TimeDelta = TimeDelta::days(7);
        let base = self.base_url.trim_end_matches('/');
        let start = end - CONTAINER_LOOKBACK;
        let start = start
            .timestamp_nanos_opt()
            .context("Invalid dashboard log start")?;
        let end = end
            .timestamp_nanos_opt()
            .context("Invalid dashboard log end")?;
        let reply: LabelReply = client
            .get(format!("{base}/loki/api/v1/label/job/values"))
            .query(&[
                ("query", scope.selector()),
                ("start", start.to_string()),
                ("end", end.to_string()),
            ])
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Read log containers from Loki")?
            .error_for_status()
            .map_err(reqwest::Error::without_url)?
            .json()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Decode log containers")?;
        ensure!(reply.status == "success", "Loki container query failed");
        let mut containers = reply.data;
        containers.retain(|name| {
            !name.is_empty()
                && name
                    .chars()
                    .nth(DashboardLogFilter::CONTAINER_LIMIT)
                    .is_none()
        });
        containers.sort_unstable();
        containers.dedup();
        Ok(containers)
    }

    async fn entries(
        &self,
        client: &Client,
        query: String,
        filter: &DashboardLogFilter,
        end: DateTime<Utc>,
    ) -> Result<Vec<DashboardLogEntry>> {
        let base = self.base_url.trim_end_matches('/');
        let start = end - filter.window.duration();
        let limit = DashboardLogFilter::ENTRY_LIMIT + 1;
        let start = start
            .timestamp_nanos_opt()
            .context("Invalid dashboard log start")?;
        let end = end
            .timestamp_nanos_opt()
            .context("Invalid dashboard log end")?;
        let reply: QueryReply<LogStream> = client
            .get(format!("{base}/loki/api/v1/query_range"))
            .query(&[
                ("query", query),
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
                .get("job")
                .or_else(|| stream.stream.get("container"))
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
                    message: parsed
                        .message
                        .filter(|text| !text.is_empty())
                        .unwrap_or(line),
                    logger: parsed.logger.as_deref().map(|value| clipped(value, 128)),
                    traceback: parsed.traceback.filter(|trace| !trace.is_empty()),
                });
            }
        }
        entries.sort_by_key(|entry| Reverse(entry.timestamp));
        Ok(entries)
    }

    async fn groups(
        &self,
        client: &Client,
        selector: &LogSelector,
        filter: &DashboardLogFilter,
        end: DateTime<Utc>,
        legacy: bool,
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
                    selector.groups(filter.window.duration().num_seconds(), legacy),
                ),
                ("time", end.to_string()),
            ])
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Group logs in Loki")?
            .error_for_status()
            .map_err(reqwest::Error::without_url)?
            .json()
            .await
            .map_err(reqwest::Error::without_url)
            .context("Decode log groups")?;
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
                message: labels.get("pu_message").cloned().unwrap_or_default(),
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
        groups.sort_by(|left, right| {
            right
                .count
                .cmp(&left.count)
                .then_with(|| left.message.cmp(&right.message))
        });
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
                Some(level @ ("DEBUG" | "INFO" | "WARNING" | "WARN" | "ERROR" | "CRITICAL")),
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
