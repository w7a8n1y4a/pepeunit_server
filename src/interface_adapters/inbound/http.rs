pub(crate) mod access_log;
pub mod billing;
pub mod dashboards;
pub mod documentation;
pub mod ethereum;
pub mod federation_links;
pub mod firmware_downloads;
pub mod firmware_environment;
pub mod firmware_updates;
pub mod icons;
pub mod instance_dashboard;
pub mod instances;
pub mod io_writes;
pub mod login;
pub mod manifests;
pub mod metrics;
pub mod mqtt;
pub mod notifications;

pub mod pipe_configuration;
pub mod public_cache;
pub mod public_dashboard;
pub mod rate_limit;
pub mod repositories;
pub mod repository_writes;
pub mod routing_timing;
pub mod sample_archives;
pub mod samples;
pub mod telegram_webhook;
pub mod unit_io;
pub mod unit_management;
pub mod units;
mod upload;
pub mod users;
mod validation;

use crate::entities::language::Language;
use std::borrow::Cow;
use std::cell::Cell;
use std::sync::{Arc, atomic::Ordering};
use std::{convert::Infallible, ops::Deref};

use axum::{
    Json, Router,
    extract::{FromRequestParts, RawQuery, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
    routing::get,
};
use bytes::Bytes;
use chrono::Utc;
use serde::Serialize;
use uuid::Uuid;

use self::validation::{Query, ValidationIssue, ValidationResponse};
use crate::entities::federation::{Peer, PeerTrust};
use crate::entities::instances::PublicRepository;
use crate::entities::shared::error_code::ErrorCode;
use crate::interface_adapters::federation::Federation;
pub use crate::interface_adapters::publication::PublishedView;
use crate::use_cases::errors::{ApplicationError, Fault, FaultKind};
use crate::use_cases::federation::{
    PeerStore, ReadPeerAddresses, ReadPeers, ReadPublicRepositories,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::pagination::PageRequest;

tokio::task_local! {
    static RESPONSE_LANGUAGE: Cell<Language>;
}

fn response_language() -> Language {
    RESPONSE_LANGUAGE.try_with(Cell::get).unwrap_or_default()
}

pub(crate) async fn localized_response(request: Request, next: axum::middleware::Next) -> Response {
    RESPONSE_LANGUAGE
        .scope(Cell::default(), next.run(request))
        .await
}

pub(crate) const REQUEST_ID_HEADER: &str = "x-request-id";
const AUTH_TOKEN_HEADER: &str = "x-auth-token";
const PRIVATE_NO_STORE: &str = "private, no-store";

fn private_json(payload: impl Serialize) -> Response {
    ([(header::CACHE_CONTROL, PRIVATE_NO_STORE)], Json(payload)).into_response()
}

pub(crate) fn authenticated<R: AgentAccounts + 'static, T: AgentTokens + 'static>(
    router: Router,
    identity: ResolveAgent<T, R>,
) -> Router {
    router.route_layer(axum::middleware::from_fn_with_state(
        Arc::new(identity),
        require_account::<R, T>,
    ))
}
async fn require_account<R: AgentAccounts, T: AgentTokens>(
    State(identity): State<Arc<ResolveAgent<T, R>>>,
    headers: SessionHeaders,
    request: Request,
    next: axum::middleware::Next,
) -> Result<Response, ApiError> {
    account_access(&identity, &headers).await?;
    Ok(next.run(request).await)
}

async fn account_access<R: AgentAccounts, T: AgentTokens>(
    identity: &ResolveAgent<T, R>,
    headers: &SessionHeaders,
) -> Result<(), ApiError> {
    let viewer = session(identity, headers).await?;
    crate::use_cases::identity::authorization::Authorization(&viewer.agent)
        .user(crate::entities::identity::UserRole::User)
        .map_err(ApiError::Fault)?;
    Ok(())
}

pub const API_V1_PATH: &str = "/api/v1";

fn published_json(body: Bytes) -> Response {
    (
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, PRIVATE_NO_STORE),
        ],
        body,
    )
        .into_response()
}

pub struct PublicApi<R, T> {
    pub network: Federation,
    pub identity: ResolveAgent<T, R>,
    pub peers: ReadPeers<R>,
    pub addresses: ReadPeerAddresses<R>,
    pub published: Arc<PublishedView>,
}

#[derive(Serialize)]
struct PeerResponse {
    #[serde(flatten)]
    peer: Peer,
    connected: bool,
}

impl PeerResponse {
    fn new(peer: Peer, network: &Federation) -> Self {
        let connected = peer
            .instance_key_hash
            .as_deref()
            .is_some_and(|hash| network.connected(hash));
        Self { peer, connected }
    }
}

#[derive(Serialize)]
struct PeersResponse {
    total_count: i64,
    peers: Vec<PeerResponse>,
}

#[derive(Serialize)]
struct AddressesResponse {
    total_count: i64,
    urls: Vec<String>,
}

#[derive(Serialize)]
struct RepositoriesResponse {
    total_count: i64,
    repos: Vec<PublicRepository>,
}

#[derive(Serialize)]
struct FaultResponse {
    detail: String,
    error_code: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    environment_issue: Option<Box<crate::entities::devices::literal::LiteralIssue>>,
}

#[derive(Serialize)]
struct StatusResponse {
    detail: &'static str,
}

enum ApiError {
    Fault(Fault),
    Internal(anyhow::Error),
    Request(ValidationResponse),
    MalformedBody,
    BodyTooLarge,
    InvalidTokenHeader,
}

struct SessionHeaders {
    headers: HeaderMap,
    verified: Option<rate_limit::VerifiedToken>,
}

impl Deref for SessionHeaders {
    type Target = HeaderMap;

    fn deref(&self) -> &HeaderMap {
        &self.headers
    }
}

impl<S: Send + Sync> FromRequestParts<S> for SessionHeaders {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        Ok(Self {
            headers: parts.headers.clone(),
            verified: parts.extensions.get::<rate_limit::VerifiedToken>().cloned(),
        })
    }
}

struct PeerQuery {
    page: PageRequest,
    trust: Vec<String>,
}

impl<R: PeerStore + AgentAccounts + 'static, T: AgentTokens + 'static> PublicApi<R, T> {
    pub fn router(self, api_prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{api_prefix}/error-codes"),
                get(Self::error_codes).head(get_only),
            )
            .route(
                &format!("{api_prefix}/instance"),
                get(Self::instance).head(get_only),
            )
            .route(
                &format!("{api_prefix}/peers/addresses"),
                get(Self::addresses).head(get_only),
            )
            .route(
                &format!("{api_prefix}/peers/repositories"),
                get(Self::repositories).head(get_only),
            )
            .route(
                &format!("{api_prefix}/peers"),
                get(Self::peers).head(get_only),
            )
            .method_not_allowed_fallback(get_only)
            .fallback(Self::not_found)
            .with_state(Arc::new(self))
    }

    async fn error_codes(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Response, ApiError> {
        account_access(&api.identity, &headers).await?;
        Ok(published_json(api.published.error_codes.clone()))
    }

    async fn instance(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Response, ApiError> {
        account_access(&api.identity, &headers).await?;
        let snapshot = api.published.snapshot.load();
        Ok(published_json(snapshot.instance_json.clone()))
    }

    async fn peers(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<Json<PeersResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let filters = PeerQuery::parse(query.as_deref())?;
        let page = api
            .peers
            .execute(
                &identity.agent,
                &filters.trust,
                filters.page,
                api.page_limit(),
            )
            .await?;
        Ok(Json(PeersResponse {
            total_count: page.total_count,
            peers: page
                .items
                .into_iter()
                .map(|peer| PeerResponse::new(peer, &api.network))
                .collect(),
        }))
    }

    async fn addresses(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<Json<AddressesResponse>, ApiError> {
        session(&api.identity, &headers).await?;
        let filters = PeerQuery::parse(query.as_deref())?;
        let page = api
            .addresses
            .execute(filters.page, api.page_limit())
            .await?;
        Ok(Json(AddressesResponse {
            total_count: page.total_count,
            urls: page.items,
        }))
    }

    async fn repositories(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<Json<RepositoriesResponse>, ApiError> {
        session(&api.identity, &headers).await?;
        let filters = PeerQuery::parse(query.as_deref())?;
        let snapshot = api.published.snapshot.load();
        let page = ReadPublicRepositories.execute(filters.page, api.page_limit(), &snapshot)?;
        Ok(Json(RepositoriesResponse {
            total_count: page.total_count,
            repos: page.items,
        }))
    }

    fn page_limit(&self) -> i32 {
        self.published.page_limit.load(Ordering::Relaxed)
    }

    async fn not_found() -> impl IntoResponse {
        (
            StatusCode::NOT_FOUND,
            Json(StatusResponse {
                detail: response_language().text("Not Found", "Не найдено"),
            }),
        )
    }
}

async fn get_only() -> impl IntoResponse {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [(axum::http::header::ALLOW, "GET")],
        Json(StatusResponse {
            detail: response_language().text("Method Not Allowed", "Метод не поддерживается"),
        }),
    )
}

async fn post_only() -> impl IntoResponse {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [(axum::http::header::ALLOW, "POST")],
        Json(StatusResponse {
            detail: response_language().text("Method Not Allowed", "Метод не поддерживается"),
        }),
    )
}

async fn anonymous_session<R: AgentAccounts, T: AgentTokens>(
    identity: &ResolveAgent<T, R>,
    headers: &SessionHeaders,
) -> Result<crate::use_cases::identity::Session, ApiError> {
    session_token(identity, request_token(headers)?, headers.verified.as_ref()).await
}
async fn session<R: AgentAccounts, T: AgentTokens>(
    identity: &ResolveAgent<T, R>,
    headers: &SessionHeaders,
) -> Result<crate::use_cases::identity::Session, ApiError> {
    let identity = anonymous_session(identity, headers).await?;
    if matches!(identity.agent, crate::entities::identity::Agent::Bot) {
        return Err(ApiError::Fault(Fault::forbidden(
            ErrorCode::AccessAgentTypeNotAllowed,
            "Authentication required",
        )));
    }
    Ok(identity)
}

fn request_session<'a, R: AgentAccounts, T: AgentTokens>(
    identity: &'a ResolveAgent<T, R>,
    request: &'a Request,
) -> impl Future<Output = Result<crate::use_cases::identity::Session, ApiError>> + Send + 'a {
    let token = request_token(request.headers());
    let verified = request.extensions().get();
    async move { session_token(identity, token?, verified).await }
}

async fn session_token<R: AgentAccounts, T: AgentTokens>(
    identity: &ResolveAgent<T, R>,
    token: Option<&str>,
    verified: Option<&rate_limit::VerifiedToken>,
) -> Result<crate::use_cases::identity::Session, ApiError> {
    let at = Utc::now();
    let viewer = if let Some(claims) = token.and_then(|token| verified?.verified(token, at)) {
        identity
            .execute_verified(claims.map_err(ApiError::Fault)?)
            .await?
    } else {
        identity.execute(token, at).await?
    };
    let _ = RESPONSE_LANGUAGE.try_with(|current| current.set(viewer.language));
    Ok(viewer)
}

fn asset_token(headers: &HeaderMap) -> Result<Option<&str>, ApiError> {
    match headers.get(header::AUTHORIZATION) {
        Some(value) => value
            .to_str()
            .ok()
            .and_then(|value| {
                let (scheme, token) = value.split_once(' ')?;
                scheme.eq_ignore_ascii_case("bearer").then_some(Some(token))
            })
            .ok_or(ApiError::InvalidTokenHeader),
        None => request_token(headers),
    }
}

fn request_token(headers: &HeaderMap) -> Result<Option<&str>, ApiError> {
    let mut values = headers.get_all(AUTH_TOKEN_HEADER).iter();
    let token = values.next();
    if values.next().is_some() {
        return Err(ApiError::InvalidTokenHeader);
    }
    token
        .map(|header| header.to_str())
        .transpose()
        .map_err(|_| ApiError::InvalidTokenHeader)
}

impl PeerQuery {
    const TRUST: &str = "trust_status";

    fn parse(query: Option<&str>) -> Result<Self, ApiError> {
        let query = Query::new(query);
        let mut trust: Vec<_> = query.all(Self::TRUST).map(str::to_owned).collect();
        let mut errors = Vec::new();
        let page = query.page(&mut errors);
        if !errors.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail: errors }));
        }
        if trust.is_empty() {
            trust.extend(
                PeerTrust::ALL
                    .iter()
                    .map(|status| status.as_wire().to_owned()),
            );
        }
        Ok(Self { page, trust })
    }
}

impl From<ApplicationError> for ApiError {
    fn from(error: ApplicationError) -> Self {
        match error {
            ApplicationError::Fault(fault) => Self::Fault(fault),
            ApplicationError::Internal(error) => Self::Internal(error),
        }
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(error: anyhow::Error) -> Self {
        Self::Internal(error)
    }
}

impl FaultResponse {
    fn respond(
        status: StatusCode,
        kind: &str,
        code: ErrorCode,
        message: Cow<'static, str>,
    ) -> Response {
        Self::respond_with_issue(status, kind, code, message, None)
    }

    fn respond_with_issue(
        status: StatusCode,
        kind: &str,
        code: ErrorCode,
        message: Cow<'static, str>,
        environment_issue: Option<Box<crate::entities::devices::literal::LiteralIssue>>,
    ) -> Response {
        let error_code = code.number();
        let language = response_language();
        let kind = language.http_reason(kind);
        let detail = format!(
            "{}: {error_code}: {kind}: {}",
            status.as_u16(),
            language.fault(code, &message)
        );
        (
            status,
            axum::Extension(access_log::Failure {
                code: error_code,
                message,
            }),
            Json(Self {
                detail,
                error_code,
                environment_issue,
            }),
        )
            .into_response()
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::Fault(fault) => {
                if matches!(
                    fault.code,
                    ErrorCode::AccountMigrationAlreadyRunning
                        | ErrorCode::InstanceMigrationLimitExceeded
                ) {
                    let status = if fault.code == ErrorCode::AccountMigrationAlreadyRunning {
                        StatusCode::TOO_MANY_REQUESTS
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    };
                    return FaultResponse::respond(
                        status,
                        "Account migration",
                        fault.code,
                        fault.message,
                    );
                }
                if matches!(fault.kind, FaultKind::Overloaded) {
                    return capacity_response(fault.message);
                }
                let (status, kind) = match fault.kind {
                    FaultKind::Invalid => (StatusCode::UNPROCESSABLE_ENTITY, "Validation Error"),
                    FaultKind::Forbidden => (StatusCode::FORBIDDEN, "No Access"),
                    FaultKind::Overloaded => unreachable!(),
                    FaultKind::UserInvalid => {
                        (StatusCode::UNPROCESSABLE_ENTITY, "User Validation Error")
                    }
                    FaultKind::PermissionInvalid => (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "Permission Validation Error",
                    ),
                    FaultKind::InstanceInvalid => (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "Instance Validation Error",
                    ),
                    FaultKind::PeerInvalid => {
                        (StatusCode::UNPROCESSABLE_ENTITY, "Peer Validation Error")
                    }
                    FaultKind::OperationTaskInvalid => (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "Operation Task Validation Error",
                    ),
                    FaultKind::GitInvalid => (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "Git Repo Validation Error",
                    ),
                    FaultKind::GitPlatformInvalid => (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "Git Platform Client Error",
                    ),
                    FaultKind::RepoInvalid => {
                        (StatusCode::UNPROCESSABLE_ENTITY, "Repo Validation Error")
                    }
                    FaultKind::JsonInvalid => {
                        (StatusCode::UNPROCESSABLE_ENTITY, "JSON Decode Error")
                    }
                    FaultKind::CipherInvalid => (StatusCode::UNPROCESSABLE_ENTITY, "Cipher Error"),
                    FaultKind::FeatureDisabled => {
                        (StatusCode::METHOD_NOT_ALLOWED, "Feature Flag Error")
                    }
                    FaultKind::DataPipeInvalid => (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "DataPipe Validation Error",
                    ),
                    FaultKind::UnitInvalid => {
                        (StatusCode::UNPROCESSABLE_ENTITY, "Unit Validation Error")
                    }
                    FaultKind::UnitIoInvalid => {
                        (StatusCode::UNPROCESSABLE_ENTITY, "UnitIO Validation Error")
                    }
                    FaultKind::MqttInvalid => (StatusCode::UNPROCESSABLE_ENTITY, "MQTT Error"),
                };
                FaultResponse::respond_with_issue(
                    status,
                    kind,
                    fault.code,
                    fault.message,
                    fault.environment_issue,
                )
            }
            Self::Request(mut body) => {
                let failure = body.detail.iter().find_map(ValidationIssue::log_failure);
                for issue in &mut body.detail {
                    issue.redact_credentials();
                    issue.localize(response_language());
                }
                let mut response = (StatusCode::UNPROCESSABLE_ENTITY, Json(body)).into_response();
                if let Some(failure) = failure {
                    response.extensions_mut().insert(failure);
                }
                response
            }
            Self::MalformedBody => (
                StatusCode::BAD_REQUEST,
                Json(StatusResponse {
                    detail: response_language().text(
                        "There was an error parsing the body",
                        "Не удалось прочитать тело запроса",
                    ),
                }),
            )
                .into_response(),
            Self::BodyTooLarge => FaultResponse::respond(
                StatusCode::PAYLOAD_TOO_LARGE,
                "Payload Too Large",
                ErrorCode::HttpBodyTooLarge,
                "Request body exceeds the instance limit".into(),
            ),
            Self::InvalidTokenHeader => FaultResponse::respond(
                StatusCode::FORBIDDEN,
                "No Access",
                ErrorCode::AccessTokenInvalid,
                "Token is invalid".into(),
            ),
            Self::Internal(error) => {
                let id = Uuid::new_v4().hyphenated();
                let mut buffer = Uuid::encode_buffer();
                let request_id: &str = id.encode_lower(&mut buffer);
                tracing::error!(request_id = %request_id, error = %format_args!("{error:#}"), "HTTP request failed");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    [(REQUEST_ID_HEADER, request_id)],
                    response_language().text("Internal Server Error", "Внутренняя ошибка сервера"),
                )
                    .into_response()
            }
        }
    }
}

fn capacity_response(message: impl Into<Cow<'static, str>>) -> Response {
    let mut response = FaultResponse::respond(
        StatusCode::SERVICE_UNAVAILABLE,
        "Service Unavailable",
        ErrorCode::HttpCapacity,
        message.into(),
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    response
}
pub mod account_migration;
pub mod account_writes;
pub mod e2e_cleanup;
pub mod federation;
pub mod instance_operations;
