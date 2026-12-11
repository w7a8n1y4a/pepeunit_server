use std::collections::BTreeMap;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use futures_util::{StreamExt, stream};
use reqwest::Client;
use serde::{Deserialize, Serialize};

use crate::entities::instances::dashboard::{
    DashboardMetric, DashboardWindow, MetricGroup, MetricKind, MetricPoint, MetricSeries,
    MetricUnit,
};
use crate::use_cases::instances::{
    InstanceHttpRuntime, monitoring::dashboard::DashboardMetricSource,
};

use self::{MetricGroup::*, MetricKind::*, MetricUnit::*};

pub struct Prometheus<R> {
    pub base_url: String,
    pub runtime: R,
}

#[derive(Clone, Copy)]
struct Panel {
    id: &'static str,
    title: &'static str,
    group: MetricGroup,
    kind: MetricKind,
    unit: MetricUnit,
    query: &'static str,
    labels: &'static [&'static str],
}

impl Panel {
    const fn new(
        id: &'static str,
        title: &'static str,
        group: MetricGroup,
        kind: MetricKind,
        unit: MetricUnit,
        query: &'static str,
        labels: &'static [&'static str],
    ) -> Self {
        Self {
            id,
            title,
            group,
            kind,
            unit,
            query,
            labels,
        }
    }

    fn response(&self, result: Option<Vec<MetricSeries>>) -> DashboardMetric {
        DashboardMetric {
            id: self.id,
            title: self.title,
            group: self.group,
            kind: self.kind,
            unit: self.unit,
            available: result.is_some(),
            series: result.unwrap_or_default(),
        }
    }
}

const PANELS: &[Panel] = &[
    Panel::new(
        "http_requests_total",
        "Requests per second by route",
        Backend,
        Series,
        PerSecond,
        r#"sum by (method, handler) (rate(http_requests_total{job="app"}[1m]))"#,
        &["method", "handler"],
    ),
    Panel::new(
        "http_requests_status",
        "Requests per second by status",
        Backend,
        Series,
        PerSecond,
        r#"sum by (status) (rate(http_requests_total{job="app"}[1m]))"#,
        &["status"],
    ),
    Panel::new(
        "http_mean_duration",
        "Average response time",
        Backend,
        Series,
        Seconds,
        r#"sum by (handler) (rate(http_request_duration_seconds_sum{job="app",handler!="none",handler!~".*/stream/?"}[1m])) /
           sum by (handler) (rate(http_request_duration_seconds_count{job="app",handler!="none",handler!~".*/stream/?"}[1m]))"#,
        &["handler"],
    ),
    Panel::new(
        "http_p50",
        "Request duration p50",
        Backend,
        Series,
        Seconds,
        r#"histogram_quantile(0.5, sum by (le, handler) (rate(http_request_duration_seconds_bucket{job="app",handler!="none",handler!~".*/stream/?"}[1m])))"#,
        &["handler"],
    ),
    Panel::new(
        "http_under_100ms",
        "Requests under 100 ms",
        Backend,
        Series,
        Ratio,
        r#"sum by (handler) (rate(http_request_duration_seconds_bucket{job="app",le="0.1",handler!="none",handler!~".*/stream/?"}[1m])) /
           sum by (handler) (rate(http_request_duration_seconds_count{job="app",handler!="none",handler!~".*/stream/?"}[1m]))"#,
        &["handler"],
    ),
    Panel::new(
        "http_p90",
        "Request duration p90",
        Backend,
        Series,
        Seconds,
        r#"histogram_quantile(0.9, sum by (le, handler) (rate(http_request_duration_seconds_bucket{job="app",handler!="none",handler!~".*/stream/?"}[1m])))"#,
        &["handler"],
    ),
    Panel::new(
        "mqtt_messages",
        "MQTT messages per second",
        Backend,
        Series,
        PerSecond,
        r#"label_replace(sum by (topic) (rate(mqtt_messages_received_total{job="app"}[1m])), "direction", "Received", "topic", ".*")
           or label_replace(sum by (topic) (rate(mqtt_messages_forwarded_total{job="app"}[1m])), "direction", "Forwarded", "topic", ".*")"#,
        &["direction", "topic"],
    ),
    Panel::new(
        "mqtt_forwards",
        "MQTT output forwards per second",
        Backend,
        Series,
        PerSecond,
        r#"sum by (topic, result) (rate(mqtt_forward_duration_seconds_count{job="app"}[1m]))"#,
        &["result", "topic"],
    ),
    Panel::new(
        "mqtt_forward_percentiles",
        "MQTT forwarding latency percentiles",
        Backend,
        Series,
        Seconds,
        r#"label_replace(histogram_quantile(0.50, sum by (le, topic) (rate(mqtt_forward_duration_seconds_bucket{job="app"}[1m]))), "quantile", "p50", "topic", ".*")
           or label_replace(histogram_quantile(0.90, sum by (le, topic) (rate(mqtt_forward_duration_seconds_bucket{job="app"}[1m]))), "quantile", "p90", "topic", ".*")
           or label_replace(histogram_quantile(0.99, sum by (le, topic) (rate(mqtt_forward_duration_seconds_bucket{job="app"}[1m]))), "quantile", "p99", "topic", ".*")"#,
        &["quantile", "topic"],
    ),
    Panel::new(
        "mqtt_mean_duration",
        "Average MQTT forwarding latency",
        Backend,
        Series,
        Seconds,
        r#"sum by (topic, result) (rate(mqtt_forward_duration_seconds_sum{job="app"}[1m])) /
           sum by (topic, result) (rate(mqtt_forward_duration_seconds_count{job="app"}[1m]))"#,
        &["result", "topic"],
    ),
    Panel::new(
        "docker_cpu",
        "Docker CPU total usage",
        Docker,
        Stat,
        Ratio,
        r#"sum(rate(docker_cpu_usage_total{job="logporter"}[1m]))"#,
        &[],
    ),
    Panel::new(
        "docker_memory",
        "Docker memory usage",
        Docker,
        Stat,
        Bytes,
        r#"sum(docker_memory_usage{job="logporter"})"#,
        &[],
    ),
    Panel::new(
        "docker_network",
        "Docker network",
        Docker,
        Stat,
        BytesPerSecond,
        r#"label_replace(sum(rate(docker_network_received_bytes{job="logporter"}[1m])), "direction", "Received", "__name__", ".*")
           or label_replace(sum(rate(docker_network_transmit_bytes{job="logporter"}[1m])), "direction", "Sent", "__name__", ".*")"#,
        &["direction"],
    ),
    Panel::new(
        "docker_disk",
        "Docker disk I/O",
        Docker,
        Stat,
        BytesPerSecond,
        r#"label_replace(sum(rate(docker_io_read_bytes{job="logporter"}[1m])), "direction", "Read", "__name__", ".*")
           or label_replace(sum(rate(docker_io_write_bytes{job="logporter"}[1m])), "direction", "Written", "__name__", ".*")"#,
        &["direction"],
    ),
    Panel::new(
        "docker_memory_heatmap",
        "Memory usage by container",
        Docker,
        Heatmap,
        Bytes,
        r#"sum by (containerName, hostname) (docker_memory_usage{job="logporter"})"#,
        &["containerName", "hostname"],
    ),
    Panel::new(
        "docker_network_rx",
        "Network received by container",
        Docker,
        Series,
        BytesPerSecond,
        r#"sum by (containerName, hostname) (rate(docker_network_received_bytes{job="logporter"}[1m]))"#,
        &["containerName", "hostname"],
    ),
    Panel::new(
        "emqx_connections",
        "Active connections",
        Emqx,
        Stat,
        Count,
        r#"sum(emqx_connections_count{job="emqx"})"#,
        &[],
    ),
    Panel::new(
        "emqx_topics",
        "Active topics",
        Emqx,
        Stat,
        Count,
        r#"max(emqx_topics_count{job="emqx"})"#,
        &[],
    ),
    Panel::new(
        "emqx_subscriptions",
        "Active subscriptions",
        Emqx,
        Stat,
        Count,
        r#"sum(emqx_suboptions_count{job="emqx"})"#,
        &[],
    ),
    Panel::new(
        "emqx_sent_total",
        "Messages sent total",
        Emqx,
        Stat,
        Count,
        r#"sum(emqx_messages_sent{job="emqx"})"#,
        &[],
    ),
    Panel::new(
        "emqx_received_total",
        "Messages received total",
        Emqx,
        Stat,
        Count,
        r#"sum(emqx_messages_received{job="emqx"})"#,
        &[],
    ),
    Panel::new(
        "emqx_retained",
        "Retained messages",
        Emqx,
        Stat,
        Count,
        r#"sum(emqx_retained_count{job="emqx"})"#,
        &[],
    ),
    Panel::new(
        "emqx_dropped_total",
        "Messages dropped total",
        Emqx,
        Stat,
        Count,
        r#"sum(emqx_messages_dropped{job="emqx"})"#,
        &[],
    ),
    Panel::new(
        "emqx_message_rate",
        "MQTT messages per second",
        Emqx,
        Series,
        PerSecond,
        r#"label_replace(sum(rate(emqx_messages_received{job="emqx"}[1m])), "direction", "Received", "__name__", ".*")
           or label_replace(sum(rate(emqx_messages_sent{job="emqx"}[1m])), "direction", "Sent", "__name__", ".*")"#,
        &["direction"],
    ),
    Panel::new(
        "emqx_traffic",
        "MQTT traffic",
        Emqx,
        Series,
        BytesPerSecond,
        r#"label_replace(sum(rate(emqx_bytes_received{job="emqx"}[1m])), "direction", "Received", "__name__", ".*")
           or label_replace(sum(rate(emqx_bytes_sent{job="emqx"}[1m])), "direction", "Sent", "__name__", ".*")"#,
        &["direction"],
    ),
];

#[derive(Serialize)]
struct QueryParameters<'a> {
    query: &'a str,
    limit: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    time: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    start: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    end: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    step: Option<i64>,
}

#[derive(Deserialize)]
struct QueryReply {
    status: String,
    data: QueryData,
}

#[derive(Deserialize)]
struct QueryData {
    result: Vec<QuerySeries>,
}

#[derive(Deserialize)]
struct QuerySeries {
    metric: BTreeMap<String, String>,
    value: Option<(f64, String)>,
    #[serde(default)]
    values: Vec<(f64, String)>,
}

impl<R: InstanceHttpRuntime> DashboardMetricSource for Prometheus<R> {
    async fn metrics(&self, window: DashboardWindow, end: DateTime<Utc>) -> Vec<DashboardMetric> {
        const PARALLEL_QUERIES: usize = 6;
        let client = match super::client(&self.runtime).await {
            Ok(client) => client,
            Err(error) => {
                tracing::warn!(%error, "Cannot connect to Prometheus for instance dashboard");
                return PANELS.iter().map(|panel| panel.response(None)).collect();
            }
        };
        let client = &client;
        stream::iter(PANELS.iter().copied().map(move |panel| async move {
            let result = self.query(client, &panel, window, end).await;
            match result {
                Ok(series) => panel.response(Some(series)),
                Err(error) => {
                    tracing::warn!(panel = panel.id, %error, "Prometheus dashboard query failed");
                    panel.response(None)
                }
            }
        }))
        .buffered(PARALLEL_QUERIES)
        .collect()
        .await
    }
}

impl<R> Prometheus<R> {
    async fn query(
        &self,
        client: &Client,
        panel: &Panel,
        window: DashboardWindow,
        end: DateTime<Utc>,
    ) -> Result<Vec<MetricSeries>> {
        const SERIES_LIMIT: usize = 64;
        let instant = panel.kind == Stat && panel.group != Docker;
        let endpoint = if instant { "query" } else { "query_range" };
        let url = format!("{}/api/v1/{endpoint}", self.base_url.trim_end_matches('/'));
        let step = window.step_seconds();
        let end_seconds = end.timestamp();
        let range_end = if panel.kind == Stat {
            end_seconds
        } else {
            end_seconds - end_seconds.rem_euclid(step)
        };
        let response: QueryReply = client
            .get(url)
            .query(&QueryParameters {
                query: panel.query,
                limit: SERIES_LIMIT,
                time: instant.then_some(end_seconds),
                start: (!instant).then_some(range_end - window.duration().num_seconds()),
                end: (!instant).then_some(range_end),
                step: (!instant).then_some(step),
            })
            .send()
            .await
            .context("Query Prometheus")?
            .error_for_status()?
            .json()
            .await
            .context("Decode Prometheus dashboard data")?;
        ensure!(response.status == "success", "Prometheus query failed");
        let mut series: Vec<_> = response
            .data
            .result
            .into_iter()
            .take(SERIES_LIMIT)
            .filter_map(|row| row.into_series(panel))
            .collect();
        series.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        Ok(series)
    }
}

impl QuerySeries {
    fn into_series(self, panel: &Panel) -> Option<MetricSeries> {
        let points: Vec<_> = self
            .values
            .into_iter()
            .chain(self.value)
            .filter_map(|(timestamp, value)| {
                let timestamp =
                    DateTime::from_timestamp_millis((timestamp * 1000.0).round() as i64)?;
                let value = value.parse::<f64>().ok()?;
                value
                    .is_finite()
                    .then_some(MetricPoint { timestamp, value })
            })
            .collect();
        if points.is_empty() {
            return None;
        }
        let name = panel
            .labels
            .iter()
            .filter_map(|label| self.metric.get(*label).map(String::as_str))
            .collect::<Vec<_>>()
            .join(" ");
        Some(MetricSeries { name, points })
    }
}
