use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::StatusCode,
    routing::{patch, post, put},
};
use serde_json::Value;

use super::repositories::RepositoryResponse;
use super::{ApiError, SessionHeaders, ValidationIssue, ValidationResponse, session};
use crate::entities::repositories::{GitCredentials, GitPlatform};
use crate::use_cases::identity::icons::IconImages;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::repositories::RepositoryCredentialVault;
use crate::use_cases::repositories::mutation::{
    GitHosting, RegisterGitRepository, RegisterRepositoryInput, RepositoryMutations,
    RepositoryScheduler, SaveRepositoryCredentials, ScheduleRepositoryFleetSync,
    ScheduleRepositorySync,
};

pub struct RepositoryWritesApi<R, T, P, V, I, D> {
    pub identity: ResolveAgent<T, R>,
    pub register: RegisterGitRepository<R, P, V, I, D>,
    pub credentials: SaveRepositoryCredentials<R, P, V>,
    pub sync: ScheduleRepositorySync<R, V, D>,
    pub fleet: ScheduleRepositoryFleetSync<D>,
}

impl<R, T, P, V, I, D> RepositoryWritesApi<R, T, P, V, I, D>
where
    R: RepositoryMutations + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    P: GitHosting + 'static,
    V: RepositoryCredentialVault + 'static,
    I: IconImages + 'static,
    D: RepositoryScheduler + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/repo");
        Router::new()
            .route(&format!("{prefix}/repos"), post(Self::register))
            .route(
                &format!("{prefix}/repos/{{uuid}}/credentials"),
                put(Self::credentials),
            )
            .route(&format!("{prefix}/repos/{{uuid}}/sync"), post(Self::sync))
            .route(&format!("{prefix}/repos/sync"), post(Self::fleet))
            .route(&base, post(Self::register))
            .route(
                &format!("{base}/set_credentials/{{uuid}}"),
                patch(Self::credentials),
            )
            .route(
                &format!("{base}/update_local_repository/{{uuid}}"),
                patch(Self::sync),
            )
            .route(&format!("{base}/update_all"), patch(Self::fleet))
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn register(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: Bytes,
    ) -> Result<(StatusCode, Json<RepositoryResponse>), ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let command = RepositoryBody::register(body)?;
        let row = api.register.execute(&identity.agent, command).await?;
        Ok((StatusCode::CREATED, Json(row.into())))
    }

    async fn credentials(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<StatusCode, ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let credentials = RepositoryBody::credentials(body)?;
        api.credentials
            .execute(&identity.agent, uuid, credentials)
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn sync(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        api.sync.execute(&identity.agent, uuid).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn fleet(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        api.fleet.execute(&identity.agent).await?;
        Ok(StatusCode::NO_CONTENT)
    }
}

struct RepositoryBody;

impl RepositoryBody {
    const PLATFORM: &str = "platform";
    const URL: &str = "repository_url";
    const PUBLIC: &str = "is_public_repository";
    const CREDENTIALS: &str = "credentials";

    fn register(body: Option<Value>) -> Result<RegisterRepositoryInput, ApiError> {
        let fields = ValidationIssue::object(body).map_err(ValidationIssue::into_request)?;
        let mut detail = Vec::new();
        let platform = ValidationIssue::required_field(&fields, Self::PLATFORM)
            .and_then(|value| {
                let [gitlab, github] = GitPlatform::ALL.map(GitPlatform::as_wire);
                value
                    .as_str()
                    .and_then(GitPlatform::from_wire)
                    .ok_or_else(|| {
                        ValidationIssue::enum_value(
                            ["body", Self::PLATFORM],
                            value.clone(),
                            format!("'{gitlab}' or '{github}'"),
                        )
                    })
            })
            .map_err(|issue| detail.push(issue));
        let url = ValidationIssue::required_field(&fields, Self::URL)
            .and_then(|value| {
                value.as_str().map(str::to_owned).ok_or_else(|| {
                    ValidationIssue::new(
                        "string_type",
                        ["body", Self::URL],
                        "Input should be a valid string",
                        value.clone(),
                    )
                })
            })
            .map_err(|issue| detail.push(issue));
        let public = ValidationIssue::required_field(&fields, Self::PUBLIC)
            .and_then(|value| {
                ValidationIssue::optional_boolean(&fields, Self::PUBLIC)?.ok_or_else(|| {
                    ValidationIssue::new(
                        "bool_type",
                        ["body", Self::PUBLIC],
                        "Input should be a valid boolean",
                        value.clone(),
                    )
                })
            })
            .map_err(|issue| detail.push(issue));
        let credentials = match fields.get(Self::CREDENTIALS) {
            None | Some(Value::Null) => None,
            Some(credentials) => Some(Self::credentials(Some(credentials.clone()))?),
        };
        match (platform, url, public) {
            (Ok(platform), Ok(repository_url), Ok(is_public_repository)) => {
                Ok(RegisterRepositoryInput {
                    platform,
                    repository_url,
                    is_public_repository,
                    credentials,
                })
            }
            _ => Err(ApiError::Request(ValidationResponse { detail })),
        }
    }

    fn credentials(body: Option<Value>) -> Result<GitCredentials, ApiError> {
        let [username, pat_token] =
            ValidationIssue::strings(body, ["username", "pat_token"], Vec::new())?;
        Ok(GitCredentials {
            username,
            pat_token,
        })
    }
}
