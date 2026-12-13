use std::{
    collections::BTreeMap,
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    response::sse::{Event, Sse},
    routing::get,
};
use chrono::{TimeDelta, Utc};
use serde_json::json;
use tokio::net::TcpListener;
use uuid::Uuid;

use crate::entities::{
    identity::{Agent, UserAgent, UserRole},
    instances::dashboard::{
        DashboardLogSource, DashboardLogView, DashboardWindow, MetricGroup, MetricKind,
    },
};
use crate::interface_adapters::{
    inbound::{http::metrics, mqtt::metrics::MqttMetrics},
    outbound::monitoring::{loki::Loki, prometheus::Prometheus},
};
use crate::use_cases::instances::{
    HttpTimeouts, InstanceHttpRuntime,
    monitoring::dashboard::{DashboardLogFilter, DashboardMetricSource, ReadDashboardLogs},
};

async fn counts_event_stream_requests_without_recording_their_duration() -> Result<()> {
    let app = Router::new()
        .route("/ordinary", get(|| async { "ok" }))
        .route(
            "/events",
            get(|| async {
                Sse::new(futures_util::stream::iter([Ok::<_, Infallible>(
                    Event::default().data("ok"),
                )]))
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let mqtt = Arc::new(MqttMetrics::new("example.com"));
    let router = metrics::instrument(app, mqtt.clone(), None);
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;
    let fetch = |path| {
        let request = client.get(format!("http://{address}{path}"));
        async move { request.send().await?.error_for_status()?.text().await }
    };

    assert_eq!(fetch("/ordinary").await?, "ok");
    assert!(fetch("/events").await?.contains("data: ok"));
    mqtt.received();
    mqtt.forwarded();
    mqtt.forwarded();
    mqtt.record_forwarding(Duration::from_micros(100), true);
    mqtt.record_forwarding(Duration::from_micros(250), true);
    mqtt.record_forwarding(Duration::from_secs(60), false);
    let report = fetch(metrics::PATH).await?;
    server.abort();

    assert!(report.lines().any(|line| {
        line == r#"http_requests_total{handler="/events",method="GET",status="2xx"} 1"#
    }));
    assert!(report.lines().all(|line| {
        !line.starts_with("http_request_duration_seconds_")
            || !line.contains(r#"handler="/events""#)
    }));
    assert!(report.lines().any(|line| {
        line == r#"http_request_duration_seconds_count{handler="/ordinary",method="GET"} 1"#
    }));
    for bound in ["0.001", "0.1", "0.5", "1.0", "60.0", "+Inf"] {
        let prefix = format!(
            r#"http_request_duration_seconds_bucket{{handler="/ordinary",method="GET",le="{bound}"}} "#
        );
        assert!(
            report.lines().any(|line| line.starts_with(&prefix)),
            "Missing {prefix}"
        );
    }
    assert!(
        report
            .lines()
            .any(|line| { line == "http_request_duration_highr_seconds_count 1" })
    );
    for sample in [
        r#"mqtt_messages_received_total{topic="example.com/+"} 1"#,
        r#"mqtt_messages_forwarded_total{topic="example.com/+"} 2"#,
        r#"mqtt_forward_duration_seconds_bucket{topic="example.com/+",result="ok",le="0.0001"} 1"#,
        r#"mqtt_forward_duration_seconds_bucket{topic="example.com/+",result="ok",le="0.00025"} 2"#,
        r#"mqtt_forward_duration_seconds_bucket{topic="example.com/+",result="error",le="+Inf"} 1"#,
        r#"mqtt_forward_duration_seconds_count{topic="example.com/+",result="ok"} 2"#,
        r#"mqtt_forward_duration_seconds_sum{topic="example.com/+",result="error"} 60"#,
    ] {
        assert!(
            report.lines().any(|line| line == sample),
            "Missing {sample}"
        );
    }
    Ok(())
}

struct DashboardRuntime;

type PrometheusQueries = Arc<Mutex<Vec<(String, usize)>>>;

impl InstanceHttpRuntime for DashboardRuntime {
    async fn http_timeouts(&self) -> Result<HttpTimeouts> {
        Ok(HttpTimeouts {
            connect: Duration::from_secs(5),
            request: Duration::from_secs(5),
        })
    }
}

async fn dashboard_queries_selected_metric_groups_and_uses_instant_stats() -> Result<()> {
    const ROUTE_COUNT: usize = 80;
    let queries = Arc::new(Mutex::new(Vec::new()));
    let router = Router::new()
        .route(
            "/api/v1/{endpoint}",
            get(
                |State(queries): State<PrometheusQueries>,
                 Path(endpoint): Path<String>,
                 Query(parameters): Query<BTreeMap<String, String>>| async move {
                    let query = &parameters["query"];
                    let limit = parameters["limit"].parse().unwrap();
                    queries.lock().unwrap().push((query.clone(), limit));
                    let series = if query.starts_with("sum by (method, handler)") {
                        (0..ROUTE_COUNT)
                            .map(|index| json!({"handler": format!("/route/{index}"), "method": "GET"}))
                            .collect()
                    } else {
                        vec![json!({"containerName": "backend", "hostname": "test"})]
                    };
                    let (key, values) = if endpoint == "query" {
                        ("value", json!([1, "42"]))
                    } else {
                        ("values", json!([[1, "41"], [2, "42"]]))
                    };
                    let results: Vec<_> = series
                        .into_iter()
                        .map(|metric| {
                            let mut result = json!({"metric": metric});
                            result[key] = values.clone();
                            result
                        })
                        .collect();
                    Json(json!({"status": "success", "data": {"result": results}}))
                },
            ),
        )
        .with_state(queries.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let prometheus = Prometheus {
        base_url: format!("http://{}", listener.local_addr()?),
        runtime: DashboardRuntime,
    };
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let now = Utc::now();
    let window = DashboardWindow::default();
    let docker = prometheus
        .metrics(window, Some(MetricGroup::Docker), now)
        .await;
    let docker_queries = std::mem::take(&mut *queries.lock().unwrap());
    let metrics = prometheus.metrics(window, None, now).await;
    server.abort();

    assert_eq!(docker_queries.len(), 10);
    assert!(
        docker_queries
            .iter()
            .all(|(query, limit)| query.contains(r#"job="logporter""#) && *limit == 64)
    );
    assert_eq!(docker.len(), 10);
    assert!(
        docker[..6]
            .iter()
            .all(|metric| metric.kind == MetricKind::Stat)
    );
    assert!(
        docker[6..]
            .iter()
            .all(|metric| metric.kind == MetricKind::Heatmap)
    );
    assert_eq!(metrics.len(), 26);
    assert!(metrics.iter().all(|metric| metric.available));
    for metric in &metrics {
        let series_count = if metric.id == "http_requests_total" {
            ROUTE_COUNT
        } else {
            1
        };
        assert_eq!(metric.series.len(), series_count, "{}", metric.id);
        let points = if metric.kind == MetricKind::Stat {
            1
        } else {
            2
        };
        assert!(
            metric
                .series
                .iter()
                .all(|series| series.points.len() == points),
            "{}",
            metric.id
        );
    }
    let queries = queries.lock().unwrap();
    let route_queries: Vec<_> = queries
        .iter()
        .filter(|(query, _)| query.contains("handler"))
        .collect();
    assert_eq!(route_queries.len(), 3);
    assert!(route_queries.iter().all(|(_, limit)| *limit == 256));
    assert!(
        queries
            .iter()
            .any(|(query, _)| query.starts_with("histogram_quantile(0.95,"))
    );
    assert!(
        queries
            .iter()
            .all(|(query, _)| !query.contains("rate(emqx_messages_sent"))
    );
    Ok(())
}

async fn finds_log_containers_outside_the_selected_window() -> Result<()> {
    let now = Utc::now();
    let inventory_start = (now - TimeDelta::days(7)).timestamp_nanos_opt().unwrap();
    let log_start = (now - TimeDelta::minutes(5)).timestamp_nanos_opt().unwrap();
    let router = Router::new()
        .route(
            "/loki/api/v1/label/job/values",
            get(
                move |Query(params): Query<BTreeMap<String, String>>| async move {
                    assert_eq!(params["query"], r#"{pepeunit_stack="true", job=~".+"}"#);
                    assert_eq!(params["start"], inventory_start.to_string());
                    Json(json!({"status": "success", "data": ["quiet", "nginx"]}))
                },
            ),
        )
        .route(
            "/loki/api/v1/query_range",
            get(
                move |Query(params): Query<BTreeMap<String, String>>| async move {
                    assert!(params["query"].starts_with(r#"{pepeunit_stack="true", job="nginx"}"#));
                    assert_eq!(params["start"], log_start.to_string());
                    Json(json!({"status": "success", "data": {"result": []}}))
                },
            ),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let read = ReadDashboardLogs(Loki {
        base_url: format!("http://{}", listener.local_addr()?),
        runtime: DashboardRuntime,
    });
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let logs = read
        .execute(
            &Agent::User(UserAgent {
                uuid: Uuid::nil(),
                role: UserRole::Owner,
            }),
            DashboardLogFilter {
                window: DashboardWindow::FiveMinutes,
                source: DashboardLogSource::Docker,
                search: Some("test".into()),
                container: Some("nginx".into()),
                levels: Vec::new(),
                view: Some(DashboardLogView::Full),
            },
            now,
        )
        .await;
    server.abort();
    let logs = logs?;
    assert!(logs.entries.is_empty());
    assert_eq!(logs.containers, ["nginx", "quiet"]);
    Ok(())
}

async fn reads_only_known_legacy_log_sources_when_promtail_is_present() -> Result<()> {
    let now = Utc::now();
    let timestamp = now.timestamp_nanos_opt().unwrap().to_string();
    let promtail = Arc::new(AtomicBool::new(true));
    let router = Router::new()
        .route(
            "/loki/api/v1/label/job/values",
            get(move |State(promtail): State<Arc<AtomicBool>>, Query(params): Query<BTreeMap<String, String>>| async move {
                if params["query"] == r#"{pepeunit_stack="true", job=~".+"}"# {
                    return Json(json!({"status": "success"}));
                }
                assert_eq!(params["query"], r#"{pepeunit_stack="", job=~"backend|clickhouse|emqx|frontend|grafana|logporter|loki|nginx|postgres|prometheus|promtail|redis"}"#);
                let mut names = vec!["redis", "backend", "emqx", "unrelated"];
                if promtail.load(Ordering::Relaxed) {
                    names.push("promtail");
                }
                Json(json!({"status": "success", "data": names}))
            }),
        )
        .route(
            "/loki/api/v1/query_range",
            get(move |Query(params): Query<BTreeMap<String, String>>| {
                let timestamp = timestamp.clone();
                async move {
                    let result = match params["query"].as_str() {
                        r#"{pepeunit_stack="", job="redis"}"# => vec![json!({
                            "stream": {"job": "redis"},
                            "values": [[timestamp, "Redis log line"]],
                        })],
                        r#"{pepeunit_stack="true", job="unrelated"}"#
                        | r#"{pepeunit_stack="true", job="redis"}"# => vec![],
                        other => panic!("Unexpected log query {other}"),
                    };
                    Json(json!({"status": "success", "data": {"result": result}}))
                }
            }),
        )
        .with_state(promtail.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let read = ReadDashboardLogs(Loki {
        base_url: format!("http://{}", listener.local_addr()?),
        runtime: DashboardRuntime,
    });
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let owner = Agent::User(UserAgent {
        uuid: Uuid::nil(),
        role: UserRole::Owner,
    });
    let logs = |container: &str| {
        read.execute(
            &owner,
            DashboardLogFilter {
                window: DashboardWindow::FiveMinutes,
                source: DashboardLogSource::Docker,
                search: None,
                container: Some(container.into()),
                levels: Vec::new(),
                view: Some(DashboardLogView::Full),
            },
            now,
        )
    };
    let redis = logs("redis").await?;
    let unrelated = logs("unrelated").await?;
    promtail.store(false, Ordering::Relaxed);
    let no_legacy_exporter = logs("redis").await?;
    server.abort();

    assert_eq!(redis.containers, ["backend", "emqx", "promtail", "redis"]);
    assert_eq!(redis.entries.len(), 1);
    assert_eq!(redis.entries[0].message, "Redis log line");
    assert!(unrelated.entries.is_empty());
    assert!(no_legacy_exporter.containers.is_empty());
    assert!(no_legacy_exporter.entries.is_empty());
    Ok(())
}

cases! {
    async counts_event_stream_requests_without_recording_their_duration,
    async dashboard_queries_selected_metric_groups_and_uses_instant_stats,
    async finds_log_containers_outside_the_selected_window,
    async reads_only_known_legacy_log_sources_when_promtail_is_present,
}
