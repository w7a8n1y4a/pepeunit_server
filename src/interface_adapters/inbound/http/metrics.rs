use std::{
    collections::BTreeMap,
    fmt::Write,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Instant,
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

#[derive(Default)]
struct HttpMetrics {
    counts: Mutex<Counters>,
}

#[derive(Clone, Default)]
struct Counters {
    routes: BTreeMap<String, RouteMetrics>,
    total_latency: Histogram,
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
    latency: Histogram,
}

#[derive(Clone, Default)]
struct Histogram {
    buckets: [u64; Self::HIGH_RES_BOUNDS.len()],
    count: u64,
    total_seconds: f64,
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

pub(super) fn path(app: &str) -> String {
    format!("{app}/metrics")
}

pub fn instrument(router: Router, app: &str) -> Router {
    let metrics = Arc::new(HttpMetrics::default());
    router
        .merge(
            Router::new()
                .route(&path(app), get(HttpMetrics::report))
                .with_state(metrics.clone()),
        )
        .layer(middleware::from_fn_with_state(
            metrics,
            HttpMetrics::observe,
        ))
}

impl HttpMetrics {
    const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

    async fn report(State(metrics): State<Arc<Self>>) -> Response {
        let snapshot = metrics
            .counts
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        (
            [(header::CONTENT_TYPE, Self::CONTENT_TYPE)],
            snapshot.render(),
        )
            .into_response()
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
            method.latency.record(elapsed, Histogram::LOW_RES_BOUNDS);
            counters
                .total_latency
                .record(elapsed, Histogram::HIGH_RES_BOUNDS);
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
        let mut output = String::new();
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
                "Latency with few buckets by method and handler.",
            ),
        ] {
            writeln!(output, "# HELP {name} {description}\n# TYPE {name} {kind}")
                .expect("Write to string");
            match name {
                Self::REQUESTS => {
                    for (handler, route) in &self.routes {
                        let handler = Self::quoted_label(handler);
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
                        let handler = Self::quoted_label(handler);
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
                        .render(&mut output, name, "", Histogram::HIGH_RES_BOUNDS)
                }
                Self::ROUTE_DURATION => {
                    for (handler, route) in &self.routes {
                        let handler = Self::quoted_label(handler);
                        for (method, samples) in &route.methods {
                            if samples.latency.count == 0 {
                                continue;
                            }
                            let labels = format!("handler={handler},method=\"{method}\"");
                            samples.latency.render(
                                &mut output,
                                name,
                                &labels,
                                Histogram::LOW_RES_BOUNDS,
                            );
                        }
                    }
                }
                _ => unreachable!("Known HTTP metrics family"),
            }
        }
        output
    }

    fn quoted_label(value: &str) -> String {
        let mut label = String::with_capacity(value.len() + 2);
        label.push('"');
        for character in value.chars() {
            match character {
                '\\' => label.push_str("\\\\"),
                '"' => label.push_str("\\\""),
                '\n' => label.push_str("\\n"),
                _ => label.push(character),
            }
        }
        label.push('"');
        label
    }
}

impl Histogram {
    const HIGH_RES_BOUNDS: &[f64] = &[
        0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1., 1.5, 2., 2.5, 3., 3.5, 4., 4.5, 5.,
        7.5, 10., 30., 60.,
    ];
    const LOW_RES_BOUNDS: &[f64] = &[0.1, 0.5, 1.];

    fn record(&mut self, seconds: f64, bounds: &[f64]) {
        let index = bounds.partition_point(|bound| *bound < seconds);
        if let Some(bucket) = self.buckets.get_mut(index) {
            *bucket += 1;
        }
        self.count += 1;
        self.total_seconds += seconds;
    }

    fn render(&self, result: &mut String, name: &str, labels: &str, bounds: &[f64]) {
        let mut count = 0;
        let label_prefix = if labels.is_empty() {
            String::new()
        } else {
            format!("{labels},")
        };
        for (index, bound) in bounds.iter().enumerate() {
            count += self.buckets[index];
            writeln!(
                result,
                "{name}_bucket{{{label_prefix}le=\"{bound:?}\"}} {count}"
            )
            .expect("Write to string");
        }
        writeln!(
            result,
            "{name}_bucket{{{label_prefix}le=\"+Inf\"}} {}",
            self.count
        )
        .expect("Write to string");
        let labels = if labels.is_empty() {
            String::new()
        } else {
            format!("{{{labels}}}")
        };
        writeln!(
            result,
            "{name}_count{labels} {}\n{name}_sum{labels} {}",
            self.count, self.total_seconds
        )
        .expect("Write to string");
    }
}
