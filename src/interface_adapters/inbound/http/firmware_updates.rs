use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    http::StatusCode,
    routing::{patch, post},
};
use serde_json::Value;

use super::units::UnitResponse;
use super::{ApiError, Query, SessionHeaders, ValidationIssue, ValidationResponse, session};
use crate::entities::devices::unit::UnitRevision;
use crate::use_cases::devices::environment::FirmwareCredentials;
use crate::use_cases::devices::firmware::{
    revisions::{
        ChangeFirmware, FirmwarePreview, FirmwareRevisionStore, FirmwareScheduler,
        PreviewFirmwareChange, ScheduleFirmwareFleet, SendLatestFirmwareUpdate,
    },
    update::SendFirmwareUpdate,
};
use crate::use_cases::devices::messages::SendDeviceMessage;
use crate::use_cases::devices::unit::UnitStateCipher;
use crate::use_cases::devices::unit_management::ProcessorNotifier;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::repositories::RepositoryTags;
use crate::use_cases::repositories::mutation::TaggedManifestReader;

pub struct FirmwareUpdatesApi<R, T, W, M, C, K, P, N, D> {
    pub identity: ResolveAgent<T, R>,
    pub change: ChangeFirmware<R, W, M, C, K, P, N>,
    pub preview: PreviewFirmwareChange<R, W, M, C, K, P, N>,
    pub update: Arc<SendFirmwareUpdate<R, W, M, P>>,
    pub latest: SendLatestFirmwareUpdate<R, W, M, C, K, P, N>,
    pub fleet: ScheduleFirmwareFleet<D>,
}

impl<R, T, W, M, C, K, P, N, D> FirmwareUpdatesApi<R, T, W, M, C, K, P, N, D>
where
    R: AgentAccounts + FirmwareRevisionStore + 'static,
    T: AgentTokens + 'static,
    W: RepositoryTags + 'static,
    M: TaggedManifestReader + 'static,
    C: UnitStateCipher + 'static,
    K: FirmwareCredentials + 'static,
    P: SendDeviceMessage + 'static,
    N: ProcessorNotifier + 'static,
    D: FirmwareScheduler + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/units");
        Router::new()
            .route(
                &format!("{prefix}/units/{{uuid}}/firmware/preview"),
                post(Self::preview),
            )
            .route(
                &format!("{prefix}/units/{{uuid}}/firmware/update"),
                post(Self::update),
            )
            .route(
                &format!("{prefix}/units/firmware/update"),
                post(Self::fleet),
            )
            .route(&format!("{base}/{{uuid}}"), patch(Self::change))
            .route(
                &format!("{base}/check_manual_update/{{uuid}}"),
                post(Self::preview),
            )
            .route(
                &format!("{base}/{{uuid}}/firmware_update"),
                post(Self::update),
            )
            .route(&format!("{base}/bulk_update"), post(Self::fleet))
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn change(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<Json<UnitResponse>, ApiError> {
        let value = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let change = RevisionBody::parse(value)?;
        Ok(Json(
            api.change
                .execute(&identity.agent, uuid, change)
                .await?
                .into(),
        ))
    }

    async fn preview(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<Json<FirmwarePreview>, ApiError> {
        let value = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let change = RevisionBody::parse(value)?;
        Ok(Json(
            api.preview.execute(&identity.agent, uuid, change).await?,
        ))
    }

    async fn update(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        RawQuery(query): RawQuery,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let mut detail = Vec::new();
        let latest = Query::new(query.as_deref())
            .boolean("latest", &mut detail)
            .unwrap_or_default();
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let sent = if latest {
            api.latest.execute(&identity.agent, uuid).await?
        } else {
            api.update.execute(&identity.agent, uuid).await?
        };
        Ok(if sent {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::CONFLICT
        })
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

struct RevisionBody;

impl RevisionBody {
    fn parse(value: Option<Value>) -> Result<UnitRevision, ApiError> {
        let fields = ValidationIssue::object(value).map_err(ValidationIssue::into_request)?;
        let mut detail = Vec::new();
        let visibility_level = fields
            .get("visibility_level")
            .filter(|value| !value.is_null())
            .and_then(|value| {
                ValidationIssue::visibility(value, "visibility_level")
                    .map_err(|issue| detail.push(issue))
                    .ok()
            });
        let name = ValidationIssue::optional_text(&fields, "name")
            .map_err(|issue| detail.push(issue))
            .ok()
            .flatten();
        let target_branch = ValidationIssue::optional_text(&fields, "target_branch")
            .map_err(|issue| detail.push(issue))
            .ok()
            .flatten();
        let is_auto_update_unit = ValidationIssue::optional_boolean(&fields, "is_auto_update_unit")
            .map_err(|issue| detail.push(issue))
            .ok()
            .flatten();
        let target_firmware_asset = fields
            .contains_key("target_firmware_asset")
            .then(|| ValidationIssue::optional_text(&fields, "target_firmware_asset"))
            .transpose()
            .map_err(|issue| detail.push(issue))
            .ok()
            .flatten();
        let repository_tag_uuid =
            ValidationIssue::optional_body_uuid(&fields, "repository_tag_uuid")
                .map_err(|issue| detail.push(issue))
                .ok()
                .flatten();
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        Ok(UnitRevision {
            visibility_level,
            name,
            target_branch,
            is_auto_update_unit,
            target_firmware_asset,
            repository_tag_uuid,
        })
    }
}
