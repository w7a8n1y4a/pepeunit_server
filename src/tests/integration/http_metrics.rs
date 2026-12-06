use std::{convert::Infallible, sync::Arc, time::Duration};

use anyhow::Result;
use axum::{
    Router,
    response::sse::{Event, Sse},
    routing::get,
};
use tokio::net::TcpListener;

use crate::interface_adapters::inbound::{http::metrics, mqtt::metrics::MqttMetrics};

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
    let router = metrics::instrument(app, "/app", mqtt.clone());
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
    let report = fetch("/app/metrics").await?;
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

cases! {
    async counts_event_stream_requests_without_recording_their_duration,
}
