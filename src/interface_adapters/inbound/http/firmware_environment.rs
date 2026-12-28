use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Serialize;
use serde_json::Number;

use super::{
    ApiError, PRIVATE_NO_STORE, SessionHeaders, ValidationIssue, get_only, private_json, session,
};
use crate::entities::identity::Agent;
use crate::use_cases::devices::environment::{
    ClearEnvironmentOverride, EnvironmentSchemaDocuments, EnvironmentStore, FirmwareCredentials,
    MeasureUnitEnvironment, ReadUnitEnvironment, ReadUnitEnvironmentSchema, ResetUnitEnvironment,
    SaveEnvironmentOverride, SaveUnitEnvironment,
};
use crate::use_cases::devices::unit::UnitStateCipher;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::repositories::RepositoryTags;
use crate::use_cases::repositories::mutation::TaggedManifestReader;

pub struct FirmwareEnvironmentApi<R, T, W, M, C, K> {
    pub identity: ResolveAgent<T, R>,
    pub read: ReadUnitEnvironment<R, W, M, C, K>,
    pub save_override: SaveEnvironmentOverride<R, W, M, C, K>,
    pub clear_override: ClearEnvironmentOverride<R>,
    pub measure: MeasureUnitEnvironment<R, W, M, C, K>,
    pub schema: ReadUnitEnvironmentSchema<R, W, M>,
    pub save: SaveUnitEnvironment<R, W, M, C, K>,
    pub reset: ResetUnitEnvironment<R>,
}

#[derive(Serialize)]
struct EnvironmentSizeResponse {
    max_chars: Number,
}

#[derive(Serialize)]
struct EnvironmentSchemaResponse {
    env_yml: String,
}

impl<R, T, W, M, C, K> FirmwareEnvironmentApi<R, T, W, M, C, K>
where
    R: AgentAccounts + EnvironmentStore + 'static,
    T: AgentTokens + 'static,
    W: RepositoryTags + 'static,
    M: EnvironmentSchemaDocuments + TaggedManifestReader + 'static,
    C: UnitStateCipher + 'static,
    K: FirmwareCredentials + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/units/{{uuid}}/env"),
                get(Self::read)
                    .patch(Self::save)
                    .delete(Self::reset)
                    .head(get_only),
            )
            .route(
                &format!("{prefix}/units/{{uuid}}/env/override"),
                post(Self::save_override).delete(Self::clear_override),
            )
            .route(
                &format!("{prefix}/units/{{uuid}}/env/max-size"),
                get(Self::measure).head(get_only),
            )
            .route(
                &format!("{prefix}/units/{{uuid}}/env/schema"),
                get(Self::schema).head(get_only),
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
        let accept = headers
            .get(header::ACCEPT)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        let accepts = |media: &str| {
            accept
                .split(',')
                .any(|item| item.trim().eq_ignore_ascii_case(media))
        };
        if accepts("text/plain") || matches!(identity.agent, Agent::Unit(_)) {
            let environment = api.read.download(&identity.agent, uuid).await?;
            return Ok((
                [
                    (header::CACHE_CONTROL, PRIVATE_NO_STORE),
                    (header::CONTENT_DISPOSITION, "attachment; filename=\".env\""),
                ],
                environment,
            )
                .into_response());
        }
        let environment = api.read.execute(&identity.agent, uuid).await?;
        if accepts("text/x-dotenv") {
            return Ok((
                [
                    (header::CACHE_CONTROL, PRIVATE_NO_STORE),
                    (header::CONTENT_TYPE, "text/x-dotenv; charset=utf-8"),
                ],
                environment.to_string(),
            )
                .into_response());
        }
        Ok(private_json(environment.0))
    }

    async fn save_override(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        body: axum::body::Body,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let bytes = axum::body::to_bytes(
            body,
            crate::entities::instances::http_limits::HttpLimits::UPLOAD_MAX_BYTES,
        )
        .await
        .map_err(|_| ApiError::BodyTooLarge)?;
        api.save_override
            .execute(&identity.agent, uuid, bytes.to_vec())
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn clear_override(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        api.clear_override.execute(&identity.agent, uuid).await?;
        Ok(StatusCode::NO_CONTENT)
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

    async fn schema(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let env_yml = api.schema.execute(&identity.agent, uuid).await?;
        Ok(private_json(EnvironmentSchemaResponse { env_yml }))
    }

    async fn save(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let text = headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|media| media.trim().eq_ignore_ascii_case("text/plain"));
        if text {
            api.save.execute_text(&identity.agent, uuid, &bytes).await?;
        } else {
            let value = ValidationIssue::body(&headers, &bytes)?;
            let [settings] = ValidationIssue::strings(value, ["env_json_string"], Vec::new())?;
            api.save.execute(&identity.agent, uuid, &settings).await?;
        }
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
