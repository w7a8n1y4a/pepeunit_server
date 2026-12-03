pub(crate) mod access_log;
pub mod dashboards;
pub mod documentation;
pub mod firmware_downloads;
pub mod firmware_environment;
pub mod firmware_updates;
pub mod grafana_auth;
pub mod icons;
pub mod instances;
pub mod io_writes;
pub mod login;
pub mod manifests;
pub mod metrics;
pub mod mqtt;
pub mod notifications;
pub mod permissions;
pub mod pipe_configuration;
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

use std::borrow::Cow;
use std::sync::{
    Arc,
    atomic::{AtomicI32, Ordering},
};

use arc_swap::ArcSwap;
use axum::{
    Json, Router,
    extract::{RawQuery, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::Utc;
use serde::Serialize;

use self::validation::{Query, ValidationIssue, ValidationResponse};
use crate::entities::federation::{Peer, PeerTrust};
use crate::entities::instances::PublicRepository;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault, FaultKind};
use crate::use_cases::federation::{
    PeerStore, ReadPeerAddresses, ReadPeers, ReadPublicRepositories,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::instances::PublishedSnapshot;
use crate::use_cases::pagination::PageRequest;

pub struct PublishedView {
    pub snapshot: Arc<ArcSwap<PublishedSnapshot>>,
    pub page_limit: AtomicI32,
}

pub struct PublicApi<R, T> {
    pub identity: ResolveAgent<T, R>,
    pub peers: ReadPeers<R>,
    pub addresses: ReadPeerAddresses<R>,
    pub published: Arc<PublishedView>,
}

#[derive(Serialize)]
struct PeersResponse {
    total_count: i64,
    peers: Vec<Peer>,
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
    InvalidTokenHeader,
}

struct PeerQuery {
    page: PageRequest,
    trust: Vec<String>,
}

impl<R: PeerStore + AgentAccounts + 'static, T: AgentTokens + 'static> PublicApi<R, T> {
    pub fn router(self, api_prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{api_prefix}/error_codes"),
                get(Self::error_codes).head(get_only),
            )
            .route(
                &format!("{api_prefix}/instances/current"),
                get(Self::instance).head(get_only),
            )
            .route(
                &format!("{api_prefix}/peers"),
                get(Self::peers).head(get_only),
            )
            .route(
                &format!("{api_prefix}/peers/urls"),
                get(Self::addresses).head(get_only),
            )
            .route(
                &format!("{api_prefix}/peers/repos"),
                get(Self::repositories).head(get_only),
            )
            .method_not_allowed_fallback(get_only)
            .fallback(Self::not_found)
            .with_state(Arc::new(self))
    }

    async fn error_codes() -> impl IntoResponse {
        Json(ErrorCode::catalog())
    }

    async fn instance(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
    ) -> Result<Response, ApiError> {
        session(&api.identity, &headers).await?;
        let snapshot = api.published.snapshot.load();
        Ok(Json(&snapshot.instance).into_response())
    }

    async fn peers(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        RawQuery(query): RawQuery,
    ) -> Result<Json<PeersResponse>, ApiError> {
        session(&api.identity, &headers).await?;
        let filters = PeerQuery::parse(query.as_deref())?;
        let page = api
            .peers
            .execute(&filters.trust, filters.page, api.page_limit())
            .await?;
        Ok(Json(PeersResponse {
            total_count: page.total_count,
            peers: page.items,
        }))
    }

    async fn addresses(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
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
        headers: HeaderMap,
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
                detail: "Not Found",
            }),
        )
    }
}

async fn get_only() -> impl IntoResponse {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [(axum::http::header::ALLOW, "GET")],
        Json(StatusResponse {
            detail: "Method Not Allowed",
        }),
    )
}

async fn post_only() -> impl IntoResponse {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [(axum::http::header::ALLOW, "POST")],
        Json(StatusResponse {
            detail: "Method Not Allowed",
        }),
    )
}

async fn session<R: AgentAccounts, T: AgentTokens>(
    identity: &ResolveAgent<T, R>,
    headers: &HeaderMap,
) -> Result<crate::use_cases::identity::Session, ApiError> {
    Ok(identity
        .execute(request_token(headers)?, Utc::now())
        .await?)
}

fn request_token(headers: &HeaderMap) -> Result<Option<&str>, ApiError> {
    const AUTH_TOKEN: &str = "x-auth-token";
    headers
        .get(AUTH_TOKEN)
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
        let error_code = code.number();
        let detail = format!("{}: {error_code}: {kind}: {message}", status.as_u16());
        (
            status,
            axum::Extension(access_log::Failure {
                code: error_code,
                message,
            }),
            Json(Self { detail, error_code }),
        )
            .into_response()
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::Fault(fault) => {
                let (status, kind) = match fault.kind {
                    FaultKind::Invalid => (StatusCode::UNPROCESSABLE_ENTITY, "Validation Error"),
                    FaultKind::Forbidden => (StatusCode::FORBIDDEN, "No Access"),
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
                    FaultKind::GrafanaInvalid => {
                        (StatusCode::UNPROCESSABLE_ENTITY, "Grafana Error")
                    }
                    FaultKind::UnitInvalid => {
                        (StatusCode::UNPROCESSABLE_ENTITY, "Unit Validation Error")
                    }
                    FaultKind::UnitIoInvalid => {
                        (StatusCode::UNPROCESSABLE_ENTITY, "UnitIO Validation Error")
                    }
                    FaultKind::MqttInvalid => (StatusCode::UNPROCESSABLE_ENTITY, "MQTT Error"),
                };
                FaultResponse::respond(status, kind, fault.code, fault.message)
            }
            Self::Request(body) => {
                let failure = body.detail.iter().find_map(ValidationIssue::log_failure);
                let mut response = (StatusCode::UNPROCESSABLE_ENTITY, Json(body)).into_response();
                if let Some(failure) = failure {
                    response.extensions_mut().insert(failure);
                }
                response
            }
            Self::MalformedBody => (
                StatusCode::BAD_REQUEST,
                Json(StatusResponse {
                    detail: "There was an error parsing the body",
                }),
            )
                .into_response(),
            Self::InvalidTokenHeader => FaultResponse::respond(
                StatusCode::FORBIDDEN,
                "No Access",
                ErrorCode::AccessTokenInvalid,
                "Token is invalid".into(),
            ),
            Self::Internal(error) => {
                tracing::error!(error = %format_args!("{error:#}"), "HTTP request failed");
                (StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error").into_response()
            }
        }
    }
}
pub mod account_writes;
pub mod e2e_cleanup;
pub mod federation;
pub mod instance_operations;
