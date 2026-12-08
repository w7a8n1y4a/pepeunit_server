use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde::Serialize;
use serde_json::Number;

use super::{ApiError, SessionHeaders, ValidationIssue, get_only, session};
use crate::entities::identity::Agent;
use crate::use_cases::devices::environment::{
    EnvironmentStore, FirmwareCredentials, MeasureUnitEnvironment, ReadUnitEnvironment,
    ResetUnitEnvironment, SaveUnitEnvironment,
};
use crate::use_cases::devices::unit::UnitStateCipher;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::repositories::RepositoryTags;
use crate::use_cases::repositories::mutation::TaggedManifestReader;

pub struct FirmwareEnvironmentApi<R, T, W, M, C, K> {
    pub identity: ResolveAgent<T, R>,
    pub read: ReadUnitEnvironment<R, W, M, C, K>,
    pub measure: MeasureUnitEnvironment<R, W, M, C, K>,
    pub save: SaveUnitEnvironment<R, W, M, C, K>,
    pub reset: ResetUnitEnvironment<R>,
}

#[derive(Serialize)]
struct EnvironmentSizeResponse {
    max_chars: Number,
}

impl<R, T, W, M, C, K> FirmwareEnvironmentApi<R, T, W, M, C, K>
where
    R: AgentAccounts + EnvironmentStore + 'static,
    T: AgentTokens + 'static,
    W: RepositoryTags + 'static,
    M: TaggedManifestReader + 'static,
    C: UnitStateCipher + 'static,
    K: FirmwareCredentials + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/units/env/{{uuid}}");
        Router::new()
            .route(
                &format!("{prefix}/units/{{uuid}}/env"),
                get(Self::read)
                    .patch(Self::save)
                    .delete(Self::reset)
                    .head(get_only),
            )
            .route(
                &format!("{prefix}/units/{{uuid}}/env/max-size"),
                get(Self::measure).head(get_only),
            )
            .route(
                &base,
                get(Self::read)
                    .head(get_only)
                    .patch(Self::save)
                    .delete(Self::reset),
            )
            .route(
                &format!("{base}/max_size"),
                get(Self::measure).head(get_only),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn read(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let dotenv = headers
            .get(header::ACCEPT)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.split(',').any(|item| item.trim() == "text/plain"));
        if dotenv || matches!(identity.agent, Agent::Unit(_)) {
            let environment = api.read.execute_file(&identity.agent, uuid).await?;
            return Ok((
                [
                    (header::CACHE_CONTROL, "private, no-store"),
                    (header::CONTENT_DISPOSITION, "attachment; filename=\".env\""),
                ],
                environment.to_string(),
            )
                .into_response());
        }
        let environment = api.read.execute(&identity.agent, uuid).await?;
        Ok(Json(environment.0).into_response())
    }

    async fn measure(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<EnvironmentSizeResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let max_chars = api
            .measure
            .execute(&identity.agent, uuid)
            .await?
            .to_string()
            .parse::<Number>()
            .map_err(anyhow::Error::from)?;
        Ok(Json(EnvironmentSizeResponse { max_chars }))
    }

    async fn save(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<StatusCode, ApiError> {
        let value = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let [settings] = ValidationIssue::strings(value, ["env_json_string"], Vec::new())?;
        api.save.execute(&identity.agent, uuid, &settings).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn reset(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        api.reset.execute(&identity.agent, uuid).await?;
        Ok(StatusCode::NO_CONTENT)
    }
}
