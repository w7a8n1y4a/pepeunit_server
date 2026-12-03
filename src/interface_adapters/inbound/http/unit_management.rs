use std::{collections::BTreeMap, fmt::Write, sync::Arc};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use serde_json::Value;

use super::units::UnitResponse;
use super::{ApiError, ValidationIssue, ValidationResponse, get_only, session};
use crate::entities::{devices::unit::UnitId, repositories::RepositoryId};
use crate::use_cases::devices::unit_management::{
    CreateUnit, ListUnitTopics, NewUnitCommand, ProcessorNotifier, RemoveUnit, UnitHistory,
    UnitManagementStore, UnitRemovalStore, UnitTopic, UnitTopics,
};
use crate::use_cases::identity::icons::IconImages;
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::repositories::mutation::{CommittedManifestReader, RepositoryFiles};
use crate::use_cases::repositories::{RepositoryCredentialVault, RepositoryWorktrees};

pub struct UnitManagementApi<R, T, W, M, I, V, P, H> {
    pub identity: ResolveAgent<T, R>,
    pub create: CreateUnit<R, W, M, I, V, P>,
    pub remove: RemoveUnit<R, H, P>,
    pub topics: ListUnitTopics<R, W, M>,
}

impl<R, T, W, M, I, V, P, H> UnitManagementApi<R, T, W, M, I, V, P, H>
where
    R: UnitManagementStore + UnitRemovalStore + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    W: RepositoryWorktrees + RepositoryFiles + 'static,
    M: CommittedManifestReader + 'static,
    I: IconImages + 'static,
    V: RepositoryCredentialVault + 'static,
    P: ProcessorNotifier + 'static,
    H: UnitHistory + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/units");
        Router::new()
            .route(&base, post(Self::create))
            .route(&format!("{base}/{{uuid}}"), delete(Self::remove))
            .route(
                &format!("{base}/io_topics/{{uuid}}"),
                get(Self::topics).head(get_only),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn create(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Result<(StatusCode, Json<UnitResponse>), ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let data = UnitBody::create(body)?;
        let unit = api.create.execute(&identity.agent, data).await?;
        Ok((StatusCode::CREATED, Json(unit.into())))
    }

    async fn remove(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        api.remove.execute(&identity.agent, UnitId(uuid)).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn topics(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path(uuid): Path<String>,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let topics = api.topics.execute(&identity.agent, uuid).await?;
        let yaml = TopicsYaml::render(topics)?;
        Ok((
            [
                (header::CONTENT_TYPE, "application/yaml"),
                (
                    header::CONTENT_DISPOSITION,
                    "attachment; filename=\"io_topics.yml\"",
                ),
            ],
            yaml,
        )
            .into_response())
    }
}

struct UnitBody;

impl UnitBody {
    fn create(body: Option<Value>) -> Result<NewUnitCommand, ApiError> {
        let fields = ValidationIssue::object(body).map_err(ValidationIssue::into_request)?;
        let mut detail = Vec::new();
        let repo_uuid =
            ValidationIssue::body_uuid(&fields, "repo_uuid").map_err(|issue| detail.push(issue));
        let visibility = ValidationIssue::required_field(&fields, "visibility_level")
            .and_then(|value| ValidationIssue::visibility(value, "visibility_level"))
            .map_err(|issue| detail.push(issue));
        let name = ValidationIssue::text(&fields, "name").map_err(|issue| detail.push(issue));
        let branch =
            ValidationIssue::text(&fields, "target_branch").map_err(|issue| detail.push(issue));
        let _ =
            Self::flag(&fields, "is_compilable_unit", false).map_err(|issue| detail.push(issue));
        let auto =
            Self::flag(&fields, "is_auto_update_unit", true).map_err(|issue| detail.push(issue));
        let tags =
            Self::flag(&fields, "is_only_tag_update", true).map_err(|issue| detail.push(issue));
        let platform = ValidationIssue::optional_text(&fields, "target_firmware_platform")
            .map_err(|issue| detail.push(issue));
        let commit = ValidationIssue::optional_text(&fields, "target_commit")
            .map_err(|issue| detail.push(issue));
        let (
            Ok(repo_uuid),
            Ok(visibility_level),
            Ok(name),
            Ok(target_branch),
            Ok(is_auto_update_unit),
            Ok(is_only_tag_update),
            Ok(target_firmware_platform),
            Ok(target_commit),
        ) = (
            repo_uuid, visibility, name, branch, auto, tags, platform, commit,
        )
        else {
            return Err(ApiError::Request(ValidationResponse { detail }));
        };
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        Ok(NewUnitCommand {
            repository: RepositoryId(repo_uuid),
            visibility_level,
            name,
            target_branch,
            is_auto_update_unit,
            is_only_tag_update,
            target_firmware_platform,
            target_commit,
        })
    }

    fn flag(
        fields: &serde_json::Map<String, Value>,
        name: &'static str,
        default: bool,
    ) -> Result<bool, ValidationIssue> {
        if matches!(fields.get(name), Some(Value::Null)) {
            return Err(ValidationIssue::new(
                "bool_type",
                ["body", name],
                "Input should be a valid boolean",
                Value::Null,
            ));
        }
        Ok(ValidationIssue::optional_boolean(fields, name)?.unwrap_or(default))
    }
}

struct TopicsYaml;

impl TopicsYaml {
    fn render(topics: UnitTopics) -> anyhow::Result<String> {
        let mut yaml = String::from("version: 1\n");
        Self::section(&mut yaml, "input", topics.input)?;
        Self::section(&mut yaml, "output", topics.output)?;
        Ok(yaml)
    }

    fn section(
        yaml: &mut String,
        name: &str,
        topics: BTreeMap<String, UnitTopic>,
    ) -> anyhow::Result<()> {
        if topics.is_empty() {
            writeln!(yaml, "{name}: {{}}")?;
            return Ok(());
        }
        writeln!(yaml, "{name}:")?;
        for (key, topic) in topics {
            writeln!(
                yaml,
                "  {}:\n    topic: {}",
                serde_json::to_string(&key)?,
                serde_json::to_string(&topic.topic)?
            )?;
            if topic.qos != 0 {
                writeln!(yaml, "    qos: {}", topic.qos)?;
            }
        }
        Ok(())
    }
}
