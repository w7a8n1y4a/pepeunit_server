use std::{
    collections::BTreeMap,
    fmt::Write,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use axum::{
    Router,
    body::{Body, Bytes},
    extract::{MatchedPath, Request, State},
    http::{HeaderMap, Method, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use http_body::{Body as HttpBody, Frame, SizeHint};

use super::PublishedView;
use super::rate_limit::LimitEvent;
use crate::interface_adapters::{
    FEDERATION_SOURCE_LABEL, FEDERATION_VERSIONS_METRIC,
    inbound::{
        metrics::{Histogram, quoted_label},
        mqtt::metrics::MqttMetrics,
    },
};

const HIGH_RES_BOUNDS: [f64; 21] = [
    0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1., 1.5, 2., 2.5, 3., 3.5, 4., 4.5, 5., 7.5,
    10., 30., 60.,
];
const ROUTE_BOUNDS: [f64; 13] = [
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5., 15., 60.,
];

pub struct HttpMetrics {
    counts: Mutex<Counters>,
    report_cache: Mutex<Option<(Instant, Bytes)>>,
    mqtt: Arc<MqttMetrics>,
    federation: Option<(String, Arc<PublishedView>)>,
}

#[derive(Clone, Default)]
struct Counters {
    routes: BTreeMap<String, RouteMetrics>,
    total_latency: Histogram<{ HIGH_RES_BOUNDS.len() }>,
    limits: BTreeMap<(&'static str, &'static str, &'static str), u64>,
}

#[derive(Clone, Default)]
struct RouteMetrics {
    methods: BTreeMap<&'static str, MethodMetrics>,
    requests: u64,
    request_bytes: u64,
    response_bytes: u64,
}

#[derive(Clone, Default)]
struct MethodMetrics {
    requests: BTreeMap<u16, u64>,
    latency: Histogram<{ ROUTE_BOUNDS.len() }>,
}

struct RequestObservation {
    metrics: Arc<HttpMetrics>,
    handler: Option<MatchedPath>,
    method: &'static str,
    started: Option<Instant>,
    request_size: u64,
    response_size: u64,
    status: u16,
}

struct ObservedBody {
    body: Body,
    observation: Option<RequestObservation>,
}

pub const PATH: &str = "/api/v1/metrics";

impl HttpMetrics {
    const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";
    const MAX_REPORT_AGE: Duration = Duration::from_secs(5);

    pub fn new(
        mqtt: Arc<MqttMetrics>,
        federation: Option<(String, Arc<PublishedView>)>,
    ) -> Arc<Self> {
        Arc::new(Self {
            counts: Mutex::default(),
            report_cache: Mutex::default(),
            mqtt,
            federation,
        })
    }

    pub fn router(self: &Arc<Self>) -> Router {
        Router::new()
            .route(PATH, get(Self::report))
            .with_state(self.clone())
    }

    pub fn observe_router(self: Arc<Self>, router: Router) -> Router {
        router.layer(middleware::from_fn_with_state(self, Self::observe))
    }

    async fn report(State(metrics): State<Arc<Self>>) -> Response {
        let report = metrics.report_bytes();
        (
            [
                (header::CONTENT_TYPE, Self::CONTENT_TYPE),
                (header::CACHE_CONTROL, "no-store"),
            ],
            report,
        )
            .into_response()
    }

    fn report_bytes(&self) -> Bytes {
        let mut cached = self
            .report_cache
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some((at, report)) = cached.as_ref()
            && at.elapsed() < Self::MAX_REPORT_AGE
        {
            return report.clone();
        }
        let snapshot = self
            .counts
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let mut report = snapshot.render();
        self.mqtt.render(&mut report);
        if let Some((address, published)) = &self.federation {
            render_federation_versions(
                &mut report,
                address,
                &published.snapshot.load().network_version_counts,
            );
        }
        let report = Bytes::from(report);
        *cached = Some((Instant::now(), report.clone()));
        report
    }

    async fn observe(State(metrics): State<Arc<Self>>, request: Request, next: Next) -> Response {
        let started = Instant::now();
        let method = match *request.method() {
            Method::GET => "GET",
            Method::POST => "POST",
            Method::PATCH => "PATCH",
            Method::DELETE => "DELETE",
            Method::PUT => "PUT",
            Method::OPTIONS => "OPTIONS",
            Method::HEAD => "HEAD",
            Method::CONNECT => "CONNECT",
            Method::TRACE => "TRACE",
            _ => "OTHER",
        };
        let handler = request.extensions().get::<MatchedPath>().cloned();
        let request_size = Self::length(request.headers()).unwrap_or_default();
        let response = next.run(request).await;
        if let Some(event) = response.extensions().get::<LimitEvent>() {
            let mut counters = metrics
                .counts
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            *counters
                .limits
                .entry((event.group, event.reason, event.outcome))
                .or_default() += 1;
        }
        let event_stream = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("text/event-stream"));
        let status = response.status().as_u16() / 100;
        let response_size = Self::length(response.headers())
            .or_else(|| response.body().size_hint().exact())
            .unwrap_or_default();
        let observation = RequestObservation {
            metrics,
            handler,
            method,
            started: (!event_stream).then_some(started),
            request_size,
            response_size,
            status,
        };
        let (parts, body) = response.into_parts();
        Response::from_parts(
            parts,
            Body::new(ObservedBody {
                body,
                observation: Some(observation),
            }),
        )
    }

    fn length(headers: &HeaderMap) -> Option<u64> {
        headers
            .get(header::CONTENT_LENGTH)?
            .to_str()
            .ok()?
            .parse()
            .ok()
    }
}

fn render_federation_versions(report: &mut String, address: &str, counts: &BTreeMap<String, i64>) {
    writeln!(
        report,
        "# HELP {FEDERATION_VERSIONS_METRIC} Active federation instances by version including this instance.\n# TYPE {FEDERATION_VERSIONS_METRIC} gauge"
    )
    .expect("Write to string");
    let address = quoted_label(address);
    for (version, count) in counts {
        let version = quoted_label(version);
        writeln!(
            report,
            "{FEDERATION_VERSIONS_METRIC}{{{FEDERATION_SOURCE_LABEL}={address},version={version}}} {count}"
        )
        .expect("Write to string");
    }
}

impl RequestObservation {
    fn finish(self) {
        let elapsed = self.started.map(|started| started.elapsed().as_secs_f64());
        let handler = self.handler.as_ref().map_or("none", MatchedPath::as_str);
        let mut counters = self
            .metrics
            .counts
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let route = match counters.routes.get_mut(handler) {
            Some(route) => route,
            None => counters.routes.entry(handler.to_owned()).or_default(),
        };
        let method = route.methods.entry(self.method).or_default();
        *method.requests.entry(self.status).or_default() += 1;
        route.requests += 1;
        route.request_bytes += self.request_size;
        route.response_bytes += self.response_size;
        if let Some(elapsed) = elapsed {
            method.latency.record(elapsed, &ROUTE_BOUNDS);
            counters.total_latency.record(elapsed, &HIGH_RES_BOUNDS);
        }
    }
}

impl HttpBody for ObservedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = Pin::new(&mut self.body).poll_frame(cx);
        if (matches!(frame, Poll::Ready(None | Some(Err(_)))) || self.body.is_end_stream())
            && let Some(observation) = self.observation.take()
        {
            observation.finish();
        }
        frame
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
}

impl Drop for ObservedBody {
    fn drop(&mut self) {
        if let Some(observation) = self.observation.take() {
            observation.finish();
        }
    }
}

impl Counters {
    const REQUESTS: &str = "http_requests_total";
    const REQUEST_SIZE: &str = "http_request_size_bytes";
    const RESPONSE_SIZE: &str = "http_response_size_bytes";
    const TOTAL_DURATION: &str = "http_request_duration_highr_seconds";
    const ROUTE_DURATION: &str = "http_request_duration_seconds";

    fn render(&self) -> String {
        const LIMITS: &str = "pepeunit_http_limits_total";
        let mut output = String::new();
        writeln!(
            output,
            "# HELP {LIMITS} Observed and enforced HTTP limits.\n# TYPE {LIMITS} counter"
        )
        .expect("Write to string");
        for ((group, reason, outcome), count) in &self.limits {
            writeln!(
                output,
                "{LIMITS}{{group=\"{group}\",reason=\"{reason}\",outcome=\"{outcome}\"}} {count}"
            )
            .expect("Write to string");
        }
        for (name, kind, description) in [
            (
                Self::REQUESTS,
                "counter",
                "Total number of requests by method, status and handler.",
            ),
            (
                Self::REQUEST_SIZE,
                "summary",
                "Content length of incoming requests by handler.",
            ),
            (
                Self::RESPONSE_SIZE,
                "summary",
                "Content length of outgoing responses by handler.",
            ),
            (
                Self::TOTAL_DURATION,
                "histogram",
                "Latency with many buckets but no API specific labels.",
            ),
            (
                Self::ROUTE_DURATION,
                "histogram",
                "Latency by method and handler.",
            ),
        ] {
            writeln!(output, "# HELP {name} {description}\n# TYPE {name} {kind}")
                .expect("Write to string");
            match name {
                Self::REQUESTS => {
                    for (handler, route) in &self.routes {
                        let handler = quoted_label(handler);
                        for (method, samples) in &route.methods {
                            for (status, count) in &samples.requests {
                                writeln!(output, "{name}{{handler={handler},method=\"{method}\",status=\"{status}xx\"}} {count}")
                                    .expect("Write to string");
                            }
                        }
                    }
                }
                Self::REQUEST_SIZE | Self::RESPONSE_SIZE => {
                    for (handler, route) in &self.routes {
                        let handler = quoted_label(handler);
                        let count = route.requests;
                        let bytes = if name == Self::REQUEST_SIZE {
                            route.request_bytes
                        } else {
                            route.response_bytes
                        };
                        writeln!(output, "{name}_count{{handler={handler}}} {count}\n{name}_sum{{handler={handler}}} {bytes}")
                            .expect("Write to string");
                    }
                }
                Self::TOTAL_DURATION => {
                    self.total_latency
                        .render(&mut output, name, "", &HIGH_RES_BOUNDS)
                }
                Self::ROUTE_DURATION => {
                    for (handler, route) in &self.routes {
                        let handler = quoted_label(handler);
                        for (method, samples) in &route.methods {
                            if samples.latency.count == 0 {
                                continue;
                            }
                            let labels = format!("handler={handler},method=\"{method}\"");
                            samples
                                .latency
                                .render(&mut output, name, &labels, &ROUTE_BOUNDS);
                        }
                    }
                }
                _ => unreachable!("Known HTTP metrics family"),
            }
        }
        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn federation_gauge_escapes_versions_and_omits_removed_series() {
        let local = "https://local.example/api/v1/instance";
        let retired = "development\"\\build\n";
        let mut counts = BTreeMap::from([("1.6.0".to_owned(), 2), (retired.to_owned(), 1)]);
        let mut report = String::new();
        render_federation_versions(&mut report, local, &counts);
        assert!(report.lines().any(|line| {
            line == r#"pepeunit_federation_instances_by_version{pepeunit_instance="https://local.example/api/v1/instance",version="development\"\\build\n"} 1"#
        }));
        counts.remove(retired);
        report.clear();
        render_federation_versions(&mut report, local, &counts);
        assert!(!report.contains("development"));
        assert!(report.lines().any(|line| {
            line == r#"pepeunit_federation_instances_by_version{pepeunit_instance="https://local.example/api/v1/instance",version="1.6.0"} 2"#
        }));
    }

    #[test]
    fn refreshes_the_report_after_five_seconds() {
        let mqtt = Arc::new(MqttMetrics::new("example.com"));
        let metrics = HttpMetrics::new(mqtt.clone(), None);
        let first = metrics.report_bytes();
        mqtt.received();
        assert_eq!(metrics.report_bytes(), first);
        metrics.report_cache.lock().unwrap().as_mut().unwrap().0 =
            Instant::now() - HttpMetrics::MAX_REPORT_AGE;
        assert_ne!(metrics.report_bytes(), first);
    }
}
