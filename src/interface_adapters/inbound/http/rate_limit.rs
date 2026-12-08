use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use axum::{
    Router,
    body::{Body, Bytes},
    extract::{ConnectInfo, MatchedPath, Request, State},
    http::{HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::Response,
};
use chrono::{DateTime, Utc};
use http_body::{Body as HttpBody, Frame, SizeHint};
use http_body_util::Limited;
use ipnet::IpNet;
use moka::sync::Cache;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

use super::{ApiError, FaultResponse, asset_token, request_token};
use crate::entities::{
    identity::AgentType,
    instances::http_limits::{HttpLimitMode, HttpLimits},
    shared::error_code::ErrorCode,
};
use crate::use_cases::devices::firmware::artifacts::FIRMWARE_ASSET_PATH;
use crate::use_cases::identity::{AgentClaims, AgentTokens};

pub const MODE_HEADER: &str = "x-pepeunit-limit-mode";

#[derive(Clone)]
pub(super) struct VerifiedToken {
    token: Arc<str>,
    at: DateTime<Utc>,
    pub(super) claims: Result<AgentClaims, crate::use_cases::errors::Fault>,
}

impl VerifiedToken {
    pub(super) fn verified(
        &self,
        token: &str,
        at: DateTime<Utc>,
    ) -> Option<Result<AgentClaims, crate::use_cases::errors::Fault>> {
        (self.at.timestamp() == at.timestamp() && &*self.token == token)
            .then(|| self.claims.clone())
    }
}

#[derive(Clone, Copy)]
pub(super) struct LimitEvent {
    pub(super) group: &'static str,
    pub(super) reason: &'static str,
    pub(super) outcome: &'static str,
}

struct Limiter<T> {
    prefix: String,
    trusted: Vec<IpNet>,
    config: HttpLimits,
    tokens: T,
    global_rate: Mutex<Bucket>,
    rates: Cache<RateKey, Arc<Mutex<Bucket>>>,
    global_slots: Arc<Semaphore>,
    slots: [Arc<Semaphore>; Group::COUNT],
    user_streams: Arc<Mutex<HashMap<Uuid, u32>>>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Group {
    General,
    Auth,
    Heavy,
    Download,
    Firmware,
    Stream,
    Mqtt,
    Telegram,
    Grafana,
    GrafanaData,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum Caller {
    Ip(IpAddr),
    User(Uuid),
    Unit(Uuid),
    Backend(Arc<str>),
    Grafana(Uuid),
    GrafanaUnitIo(Uuid),
    Service,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum RateKey {
    Caller(Caller),
    Auth(IpAddr),
    Write(Caller),
    Group(Group, Caller),
}

struct Bucket {
    at: Instant,
    available: f64,
}

#[derive(Default)]
struct Permits {
    global: Option<OwnedSemaphorePermit>,
    group: Option<OwnedSemaphorePermit>,
    stream: Option<StreamPermit>,
}

struct StreamPermit {
    streams: Arc<Mutex<HashMap<Uuid, u32>>>,
    user: Uuid,
}

struct PermittedBody {
    body: Body,
    permits: Option<Permits>,
}

enum Rejection {
    Rate(Duration, &'static str),
    Busy(&'static str),
    Body,
}

pub fn layer<T: AgentTokens + 'static>(
    router: Router,
    prefix: &str,
    trusted: Vec<IpNet>,
    config: HttpLimits,
    tokens: T,
) -> Router {
    let slots = Group::ALL.map(|group| Arc::new(Semaphore::new(group.slots())));
    let limiter = Limiter {
        prefix: prefix.to_owned(),
        trusted,
        tokens,
        global_rate: Mutex::new(Bucket::new()),
        rates: Cache::builder()
            .max_capacity(32_768)
            .time_to_idle(Duration::from_secs(300))
            .build(),
        global_slots: Arc::new(Semaphore::new(HttpLimits::MAX_IN_FLIGHT)),
        slots,
        config,
        user_streams: Arc::default(),
    };
    router.layer(middleware::from_fn_with_state(
        Arc::new(limiter),
        Limiter::check_request,
    ))
}

impl<T: AgentTokens + 'static> Limiter<T> {
    async fn check_request(
        State(limiter): State<Arc<Self>>,
        mut request: Request,
        next: Next,
    ) -> Response {
        let Some(path) = request.uri().path().strip_prefix(&limiter.prefix) else {
            return next.run(request).await;
        };
        if !path.is_empty() && !path.starts_with('/') {
            return next.run(request).await;
        }
        let path = request
            .extensions()
            .get::<MatchedPath>()
            .and_then(|path| path.as_str().strip_prefix(&limiter.prefix))
            .unwrap_or("");
        let group = Group::for_route(path, request.method());
        let upload = matches!(
            path,
            "/unit_ios/set_data_pipe_data_csv"
                | "/icons"
                | "/unit_manifests/validate"
                | "/unit_manifests/readme"
                | "/manifests/validate"
                | "/manifests/readme"
                | "/unit_ios/check_data_pipe_config"
                | "/data-pipes/validate"
                | "/unit_ios/set_data_pipe_config"
                | "/units/env/{uuid}"
                | "/units/{uuid}/env"
                | "/units/set_state_storage/{uuid}"
        ) || match path {
            "/data-pipes/{uuid}/samples/csv" => *request.method() == Method::POST,
            "/data-pipes/{uuid}/config" | "/units/{uuid}/storage" => {
                *request.method() == Method::PUT
            }
            _ => false,
        };
        let maximum = if upload {
            HttpLimits::UPLOAD_MAX_BYTES
        } else {
            HttpLimits::JSON_MAX_BYTES
        };
        let now = Instant::now();
        let mode = limiter.config.pu_http_limit_mode;
        let mut rejection = limiter
            .global_rate
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .check(now, f64::from(limiter.config.pu_http_global_rps), 1)
            .map(|wait| Rejection::Rate(wait, "instance"));
        if let (HttpLimitMode::Enforce, Some(rejection)) = (mode, &rejection) {
            return rejection.respond(group, mode);
        }
        let ip = limiter.ip(&request);
        let verified = limiter.verify(&request, group);
        let caller = Caller::identify(verified.as_ref(), ip);
        let user = match caller {
            Caller::User(user) => Some(user),
            _ => None,
        };
        let applying = limiter.rates(group, request.method(), ip, caller, now);
        rejection = rejection.or(applying);
        if let (HttpLimitMode::Enforce, Some(rejection)) = (mode, &rejection) {
            return rejection.respond(group, mode);
        }
        if request.body().size_hint().lower() > maximum as u64 {
            return Rejection::Body.respond(group, mode);
        }

        let (permits, saturated) = limiter.enter(group, user);
        rejection = rejection.or(saturated);
        if let (HttpLimitMode::Enforce, Some(rejection)) = (mode, &rejection) {
            return rejection.respond(group, mode);
        }
        if let Some(verified) = verified {
            request.extensions_mut().insert(verified);
        }
        let (parts, body) = request.into_parts();
        let mut response = next
            .run(Request::from_parts(
                parts,
                Body::new(Limited::new(body, maximum)),
            ))
            .await;
        if response.status() == StatusCode::PAYLOAD_TOO_LARGE {
            return Rejection::Body.respond(group, mode);
        }
        response
            .headers_mut()
            .insert(MODE_HEADER, mode_header(mode));
        if let Some(rejection) = rejection {
            response
                .extensions_mut()
                .insert(rejection.event(group, "observed"));
        }
        if group.holds_body() && response.status().is_success() && !response.body().is_end_stream()
        {
            let (parts, body) = response.into_parts();
            return Response::from_parts(
                parts,
                Body::new(PermittedBody {
                    body,
                    permits: Some(permits),
                }),
            );
        }
        response
    }

    fn ip(&self, request: &Request) -> IpAddr {
        let peer = request
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map_or(Ipv4Addr::LOCALHOST.into(), |info| {
                info.0.ip().to_canonical()
            });
        if self.trusted.iter().any(|network| network.contains(&peer)) {
            let mut forwarded = request.headers().get_all("x-real-ip").iter();
            if let Some(value) = forwarded.next()
                && forwarded.next().is_none()
                && let Some(ip) = value
                    .to_str()
                    .ok()
                    .and_then(|value| value.parse::<IpAddr>().ok())
            {
                return ip.to_canonical();
            }
        }
        peer
    }

    fn verify(&self, request: &Request, group: Group) -> Option<VerifiedToken> {
        let token = if group == Group::Firmware {
            asset_token(request.headers())
        } else {
            request_token(request.headers())
        }
        .ok()
        .flatten()
        .filter(|token| !token.is_empty())?;
        let at = Utc::now();
        Some(VerifiedToken {
            token: Arc::from(token),
            at,
            claims: self.tokens.verify(token, at),
        })
    }

    fn rates(
        &self,
        group: Group,
        method: &Method,
        ip: IpAddr,
        caller: Caller,
        now: Instant,
    ) -> Option<Rejection> {
        let config = &self.config;
        let check = |key, rate, minimum, reason| {
            self.rates
                .get_with(key, || Arc::new(Mutex::new(Bucket::new())))
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .check(now, rate, minimum)
                .map(|wait| Rejection::Rate(wait, reason))
        };
        if group.service() {
            let rate = f64::from(HttpLimits::SERVICE_RPS);
            return check(RateKey::Group(group, caller), rate, 1, "service_source")
                .or_else(|| check(RateKey::Group(group, Caller::Service), rate, 1, "service"));
        }
        let (rate, reason) = if matches!(caller, Caller::Ip(_)) {
            (config.pu_http_anonymous_rps, "ip")
        } else {
            (config.pu_http_agent_rps, "agent")
        };
        check(RateKey::Caller(caller.clone()), f64::from(rate), 1, reason)
            .or_else(|| match group {
                Group::Auth => check(
                    RateKey::Auth(ip),
                    f64::from(HttpLimits::AUTH_RPM) / 60.0,
                    4,
                    "auth",
                ),
                Group::Heavy | Group::Download | Group::Firmware | Group::Stream => check(
                    RateKey::Group(group, caller.clone()),
                    f64::from(HttpLimits::HEAVY_RPS),
                    1,
                    "route_group",
                ),
                _ => None,
            })
            .or_else(|| {
                matches!(
                    *method,
                    Method::POST | Method::PATCH | Method::PUT | Method::DELETE
                )
                .then(|| {
                    check(
                        RateKey::Write(caller),
                        f64::from(HttpLimits::WRITE_RPS),
                        1,
                        "writes",
                    )
                })
                .flatten()
            })
    }

    fn enter(&self, group: Group, user: Option<Uuid>) -> (Permits, Option<Rejection>) {
        let mut permits = Permits::default();
        if group != Group::Stream {
            permits.global = self.global_slots.clone().try_acquire_owned().ok();
        }
        if group != Group::General {
            permits.group = self.slots[group as usize].clone().try_acquire_owned().ok();
        }
        if group == Group::Stream
            && let Some(user) = user
        {
            permits.stream =
                StreamPermit::enter(&self.user_streams, user, HttpLimits::SSE_MAX_PER_USER);
        }
        let full = if group != Group::Stream && permits.global.is_none() {
            Some(Rejection::Busy("instance_concurrency"))
        } else if group != Group::General && permits.group.is_none() {
            Some(Rejection::Busy("group_concurrency"))
        } else if group == Group::Stream && user.is_some() && permits.stream.is_none() {
            Some(Rejection::Busy("user_streams"))
        } else {
            None
        };
        (permits, full)
    }
}

impl Group {
    const COUNT: usize = 10;
    const ALL: [Self; Self::COUNT] = [
        Self::General,
        Self::Auth,
        Self::Heavy,
        Self::Download,
        Self::Firmware,
        Self::Stream,
        Self::Mqtt,
        Self::Telegram,
        Self::Grafana,
        Self::GrafanaData,
    ];

    fn for_route(path: &str, method: &Method) -> Self {
        match path {
            "/auth/token"
            | "/auth/challenge"
            | "/auth/telegram-link"
            | "/users/auth"
            | "/users/auth/challenge"
            | "/users/generate_verification_link/" => Self::Auth,
            "/users" if *method == Method::POST => Self::Auth,
            "/mqtt/auth" | "/units/auth" => Self::Mqtt,
            "/bot" => Self::Telegram,
            "/grafana/datasource" | "/grafana/datasource/" => Self::GrafanaData,
            "/grafana/login-ticket" | "/grafana/login_ticket" | "/grafana/enter" => Self::Grafana,
            "/notifications/stream" => Self::Stream,
            FIRMWARE_ASSET_PATH | "/units/firmware/asset/{uuid}" => Self::Firmware,
            "/data-pipes/{uuid}/samples/csv" if *method == Method::POST => Self::Heavy,
            "/data-pipes/{uuid}/samples/csv"
            | "/unit-logs/{uuid}/export"
            | "/units/logs/{uuid}"
            | "/unit_ios/get_data_pipe_data_csv/{uuid}" => Self::Download,
            "/units/{uuid}/storage" | "/data-pipes/{uuid}/config" if *method == Method::PUT => {
                Self::Heavy
            }
            "/data-pipes/{uuid}/samples"
            | "/data-pipes/validate"
            | "/instance/resources"
            | "/instance/traffic"
            | "/unit-logs"
            | "/units/{uuid}/firmware/preview"
            | "/manifests/validate"
            | "/manifests/readme"
            | "/units/{uuid}/env"
            | "/maintenance/test-data"
            | "/maintenance/test-users/{uuid}"
            | "/unit_ios/get_data_pipe_data/"
            | "/unit_ios/set_data_pipe_data_csv"
            | "/unit_ios/delete_data_pipe_data/{uuid}"
            | "/instances/resources"
            | "/instances/resources/network_traffic"
            | "/units/log_list/"
            | "/units/check_manual_update/{uuid}"
            | "/unit_manifests/validate"
            | "/unit_manifests/readme"
            | "/unit_ios/check_data_pipe_config"
            | "/unit_ios/set_data_pipe_config"
            | "/units/env/{uuid}"
            | "/units/set_state_storage/{uuid}"
            | "/instances/api_e2e_data"
            | "/users/api_e2e/{uuid}" => Self::Heavy,
            path if path.starts_with("/grafana/oidc/") => Self::Grafana,
            _ => Self::General,
        }
    }

    fn slots(self) -> usize {
        match self {
            Self::General => 0,
            Self::Auth => HttpLimits::AUTH_MAX_IN_FLIGHT,
            Self::Heavy | Self::Download | Self::Firmware | Self::GrafanaData => {
                HttpLimits::HEAVY_MAX_IN_FLIGHT
            }
            Self::Stream => HttpLimits::SSE_MAX_CONNECTIONS,
            Self::Mqtt | Self::Telegram | Self::Grafana => HttpLimits::SERVICE_MAX_IN_FLIGHT,
        }
    }

    fn service(self) -> bool {
        matches!(
            self,
            Self::Mqtt | Self::Telegram | Self::Grafana | Self::GrafanaData
        )
    }

    fn holds_body(self) -> bool {
        matches!(self, Self::Download | Self::Firmware | Self::Stream)
    }

    const fn label(self) -> &'static str {
        match self {
            Self::General => "general",
            Self::Auth => "auth",
            Self::Heavy => "heavy",
            Self::Download => "download",
            Self::Firmware => "firmware",
            Self::Stream => "stream",
            Self::Mqtt => "mqtt_auth",
            Self::Telegram => "telegram",
            Self::Grafana => "grafana_auth",
            Self::GrafanaData => "grafana_data",
        }
    }
}

impl Caller {
    fn identify(verified: Option<&VerifiedToken>, ip: IpAddr) -> Self {
        let claims = verified.and_then(|verified| verified.claims.as_ref().ok());
        match claims.map(|claims| (claims.kind, claims.uuid, claims.domain.as_deref())) {
            Some((AgentType::User, Some(uuid), _)) => Self::User(uuid),
            Some((AgentType::Unit, Some(uuid), _)) => Self::Unit(uuid),
            Some((AgentType::Backend, _, Some(domain))) => Self::Backend(Arc::from(domain)),
            Some((AgentType::Grafana, Some(uuid), _)) => Self::Grafana(uuid),
            Some((AgentType::GrafanaUnitIo, Some(uuid), _)) => Self::GrafanaUnitIo(uuid),
            _ => Self::Ip(ip),
        }
    }
}

impl Bucket {
    fn new() -> Self {
        Self {
            at: Instant::now(),
            available: f64::INFINITY,
        }
    }

    fn check(&mut self, now: Instant, rate: f64, minimum: u32) -> Option<Duration> {
        let maximum = (rate * f64::from(HttpLimits::BURST_SECONDS)).max(f64::from(minimum));
        let elapsed = now.saturating_duration_since(self.at);
        self.at = self.at.max(now);
        self.available = (self.available + elapsed.as_secs_f64() * rate).min(maximum);
        if self.available >= 1.0 {
            self.available -= 1.0;
            return None;
        }
        Some(Duration::from_secs_f64((1.0 - self.available) / rate))
    }
}

impl StreamPermit {
    fn enter(streams: &Arc<Mutex<HashMap<Uuid, u32>>>, user: Uuid, maximum: u32) -> Option<Self> {
        let mut active = streams.lock().unwrap_or_else(|error| error.into_inner());
        let count = active.entry(user).or_default();
        if *count >= maximum {
            return None;
        }
        *count += 1;
        Some(Self {
            streams: streams.clone(),
            user,
        })
    }
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        let mut active = self
            .streams
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(count) = active.get_mut(&self.user) {
            *count -= 1;
            if *count == 0 {
                active.remove(&self.user);
            }
        }
    }
}

impl HttpBody for PermittedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = Pin::new(&mut self.body).poll_frame(cx);
        if self.body.is_end_stream() || matches!(frame, Poll::Ready(None | Some(Err(_)))) {
            self.permits.take();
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

impl Rejection {
    fn event(&self, group: Group, outcome: &'static str) -> LimitEvent {
        let reason = match self {
            Self::Rate(_, reason) | Self::Busy(reason) => reason,
            Self::Body => "body_bytes",
        };
        LimitEvent {
            group: group.label(),
            reason,
            outcome,
        }
    }

    fn respond(&self, group: Group, mode: HttpLimitMode) -> Response {
        let mut response = match self {
            Self::Rate(wait, _) => {
                let retry = wait.as_secs() + u64::from(wait.subsec_nanos() > 0);
                let mut response = FaultResponse::respond(
                    StatusCode::TOO_MANY_REQUESTS,
                    "Rate Limit",
                    ErrorCode::HttpRateLimit,
                    "Request rate exceeded".into(),
                );
                response
                    .headers_mut()
                    .insert(header::RETRY_AFTER, HeaderValue::from(retry.max(1)));
                response
            }
            Self::Busy(_) => super::capacity_response("Server request capacity reached"),
            Self::Body => super::IntoResponse::into_response(ApiError::BodyTooLarge),
        };
        response
            .headers_mut()
            .insert(MODE_HEADER, mode_header(mode));
        response
            .extensions_mut()
            .insert(self.event(group, "rejected"));
        response
    }
}

fn mode_header(mode: HttpLimitMode) -> HeaderValue {
    HeaderValue::from_static(mode.as_str())
}
