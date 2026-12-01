use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    http::{HeaderMap, StatusCode},
    routing::{patch, post},
};
use serde_json::Value;

use super::units::UnitResponse;
use super::{ApiError, Query, ValidationIssue, ValidationResponse, session};
use crate::entities::devices::{firmware::BackendCommand, unit::UnitRevision};
use crate::use_cases::devices::environment::FirmwareCredentials;
use crate::use_cases::devices::firmware::{
    commands::SendUnitCommand,
    revisions::{
        ChangeFirmware, FirmwarePreview, FirmwareRevisionStore, FirmwareScheduler,
        PreviewFirmwareChange, ScheduleFirmwareFleet,
    },
};
use crate::use_cases::devices::messages::SendDeviceMessage;
use crate::use_cases::devices::unit::UnitStateCipher;
use crate::use_cases::devices::unit_logs::UnitLogHistory;
use crate::use_cases::devices::unit_management::ProcessorNotifier;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::repositories::RepositoryWorktrees;
use crate::use_cases::repositories::mutation::{CommittedManifestReader, RepositoryFiles};

pub struct FirmwareUpdatesApi<R, T, W, M, C, K, H, P, N, D> {
    pub identity: ResolveAgent<T, R>,
    pub change: ChangeFirmware<R, W, M, C, K, H, P, N>,
    pub preview: PreviewFirmwareChange<R, W, M, C, K, H, P, N>,
    pub command: Arc<SendUnitCommand<R, W, M, H, P>>,
    pub fleet: ScheduleFirmwareFleet<D>,
}

impl<R, T, W, M, C, K, H, P, N, D> FirmwareUpdatesApi<R, T, W, M, C, K, H, P, N, D>
where
    R: AgentAccounts + FirmwareRevisionStore + 'static,
    T: AgentTokens + 'static,
    W: RepositoryWorktrees + RepositoryFiles + 'static,
    M: CommittedManifestReader + 'static,
    C: UnitStateCipher + 'static,
    K: FirmwareCredentials + 'static,
    H: UnitLogHistory + 'static,
    P: SendDeviceMessage + 'static,
    N: ProcessorNotifier + 'static,
    D: FirmwareScheduler + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/units");
        Router::new()
            .route(&format!("{base}/{{uuid}}"), patch(Self::change))
            .route(
                &format!("{base}/check_manual_update/{{uuid}}"),
                post(Self::preview),
            )
            .route(
                &format!("{base}/send_command_to_input_base_topic/{{uuid}}"),
                post(Self::command),
            )
            .route(&format!("{base}/bulk_update"), post(Self::fleet))
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn change(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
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
        headers: HeaderMap,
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

    async fn command(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path(uuid): Path<String>,
        RawQuery(query): RawQuery,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let mut detail = Vec::new();
        let uuid = ValidationIssue::uuid("path", "uuid", &uuid).map_err(|issue| detail.push(issue));
        let query = Query::new(query.as_deref());
        let command = RevisionBody::command(&query).map_err(|issue| detail.push(issue));
        let (Ok(uuid), Ok(command)) = (uuid, command) else {
            return Err(ApiError::Request(ValidationResponse { detail }));
        };
        api.command.execute(&identity.agent, uuid, command).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn fleet(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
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
        let _ = ValidationIssue::optional_boolean(&fields, "is_compilable_unit")
            .map_err(|issue| detail.push(issue));
        let is_auto_update_unit = ValidationIssue::optional_boolean(&fields, "is_auto_update_unit")
            .map_err(|issue| detail.push(issue))
            .ok()
            .flatten();
        let is_only_tag_update = ValidationIssue::optional_boolean(&fields, "is_only_tag_update")
            .map_err(|issue| detail.push(issue))
            .ok()
            .flatten();
        let target_firmware_platform =
            ValidationIssue::optional_text(&fields, "target_firmware_platform")
                .map_err(|issue| detail.push(issue))
                .ok()
                .flatten();
        let target_commit = ValidationIssue::optional_text(&fields, "target_commit")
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
            is_only_tag_update,
            target_firmware_platform,
            target_commit,
        })
    }

    fn command(query: &Query<'_>) -> Result<BackendCommand, ValidationIssue> {
        const NAME: &str = "command";
        let input = query
            .one(NAME)
            .ok_or_else(|| ValidationIssue::missing(["query", NAME], Value::Null))?;
        serde_json::from_value(Value::from(input)).map_err(|_| {
            let [update, env, topics, log, reset] = BackendCommand::ALL.map(|item| {
                serde_json::to_value(item)
                    .ok()
                    .and_then(|value| value.as_str().map(str::to_owned))
                    .unwrap_or_default()
            });
            ValidationIssue::enum_value(
                ["query", NAME],
                input,
                format!("'{update}', '{env}', '{topics}', '{log}' or '{reset}'"),
            )
        })
    }
}
