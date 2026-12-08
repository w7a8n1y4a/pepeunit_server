use std::sync::{Arc, atomic::Ordering};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, RawQuery, State},
    http::StatusCode,
    routing::{delete, get, post},
};
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only,
    session,
};
use crate::entities::identity::permissions::{PermissionEntity, PermissionGrant};
use crate::use_cases::identity::permissions::{
    GrantRequest, GrantResourcePermission, ListResourcePermissions, PermissionFilter,
    PermissionStore, RevokeResourcePermission,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::pagination::PageRequest;

pub struct PermissionsApi<R, T> {
    pub identity: ResolveAgent<T, R>,
    pub grant: GrantResourcePermission<R>,
    pub list: ListResourcePermissions<R>,
    pub revoke: RevokeResourcePermission<R>,
    pub instance: Arc<PublishedView>,
}

#[derive(Serialize)]
struct PermissionResponse {
    uuid: Uuid,
    agent_uuid: Uuid,
    agent_type: PermissionEntity,
    resource_uuid: Uuid,
    resource_type: PermissionEntity,
}

#[derive(Serialize)]
struct PermissionsResponse {
    count: i64,
    permissions: Vec<PermissionResponse>,
}

impl From<PermissionGrant> for PermissionResponse {
    fn from(grant: PermissionGrant) -> Self {
        Self {
            uuid: grant.uuid,
            agent_uuid: grant.holder.uuid(),
            agent_type: grant.holder.kind(),
            resource_uuid: grant.resource.uuid(),
            resource_type: grant.resource.kind(),
        }
    }
}

impl<R: PermissionStore + AgentAccounts + 'static, T: AgentTokens + 'static> PermissionsApi<R, T> {
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/permissions"),
                get(Self::list)
                    .post(Self::create)
                    .delete(Self::revoke)
                    .head(get_only),
            )
            .route(&format!("{prefix}/permission"), post(Self::create))
            .route(
                &format!("{prefix}/permission/get_resource_agents"),
                get(Self::list).head(get_only),
            )
            .route(
                &format!("{prefix}/permission/{{uuid}}"),
                delete(Self::revoke),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn create(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: Bytes,
    ) -> Result<(StatusCode, Json<PermissionResponse>), ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let request = PermissionFields::create(body)?;
        let grant = api.grant.execute(&identity.agent, request).await?;
        Ok((StatusCode::CREATED, Json(grant.into())))
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw_query): RawQuery,
    ) -> Result<Json<PermissionsResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = PermissionFields::filter(raw_query.as_deref())?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let grants = api
            .list
            .execute(&identity.agent, filter, page, maximum)
            .await?;
        Ok(Json(PermissionsResponse {
            count: grants.total_count,
            permissions: grants
                .items
                .into_iter()
                .map(PermissionResponse::from)
                .collect(),
        }))
    }

    async fn revoke(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw_query): RawQuery,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (agent_uuid, resource_uuid) = PermissionFields::pair(raw_query.as_deref())?;
        api.revoke
            .execute(&identity.agent, agent_uuid, resource_uuid)
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }
}

struct PermissionFields;

impl PermissionFields {
    const AGENT_UUID: &str = "agent_uuid";
    const AGENT_TYPE: &str = "agent_type";
    const RESOURCE_UUID: &str = "resource_uuid";
    const RESOURCE_TYPE: &str = "resource_type";

    fn create(body: Option<Value>) -> Result<GrantRequest, ApiError> {
        let body = ValidationIssue::object(body).map_err(ValidationIssue::into_request)?;
        let mut detail = Vec::new();
        let uuid = |name| ValidationIssue::body_uuid(&body, name);
        let kind = |name| {
            ValidationIssue::required_field(&body, name)
                .and_then(|input| Self::kind(input, ["body", name]))
        };
        let agent_uuid = uuid(Self::AGENT_UUID).map_err(|issue| detail.push(issue));
        let agent_type = kind(Self::AGENT_TYPE).map_err(|issue| detail.push(issue));
        let resource_uuid = uuid(Self::RESOURCE_UUID).map_err(|issue| detail.push(issue));
        let resource_type = kind(Self::RESOURCE_TYPE).map_err(|issue| detail.push(issue));
        match (agent_uuid, agent_type, resource_uuid, resource_type) {
            (Ok(agent_uuid), Ok(agent_type), Ok(resource_uuid), Ok(resource_type)) => {
                Ok(GrantRequest {
                    agent_uuid,
                    agent_type,
                    resource_uuid,
                    resource_type,
                })
            }
            _ => Err(ApiError::Request(ValidationResponse { detail })),
        }
    }

    fn filter(raw: Option<&str>) -> Result<(PermissionFilter, PageRequest), ApiError> {
        let query = Query::new(raw);
        let mut detail = Vec::new();
        let resource_uuid = query
            .required_uuid(Self::RESOURCE_UUID)
            .map_err(|issue| detail.push(issue));
        let resource_type = query
            .one(Self::RESOURCE_TYPE)
            .ok_or_else(|| ValidationIssue::missing(["query", Self::RESOURCE_TYPE], Value::Null))
            .and_then(|input| Self::kind(&Value::from(input), ["query", Self::RESOURCE_TYPE]))
            .map_err(|issue| detail.push(issue));
        let agent_type = query.one(Self::AGENT_TYPE).and_then(|input| {
            Self::kind(&Value::from(input), ["query", Self::AGENT_TYPE])
                .map_err(|issue| detail.push(issue))
                .ok()
        });
        let page = query.page(&mut detail);
        match (resource_uuid, resource_type) {
            (Ok(resource_uuid), Ok(resource_type)) if detail.is_empty() => Ok((
                PermissionFilter {
                    resource_uuid,
                    resource_type,
                    agent_type,
                },
                page,
            )),
            _ => Err(ApiError::Request(ValidationResponse { detail })),
        }
    }

    fn pair(raw: Option<&str>) -> Result<(Uuid, Uuid), ApiError> {
        let query = Query::new(raw);
        let mut detail = Vec::new();
        let agent_uuid = query
            .required_uuid(Self::AGENT_UUID)
            .map_err(|issue| detail.push(issue));
        let resource_uuid = query
            .required_uuid(Self::RESOURCE_UUID)
            .map_err(|issue| detail.push(issue));
        match (agent_uuid, resource_uuid) {
            (Ok(agent), Ok(resource)) => Ok((agent, resource)),
            _ => Err(ApiError::Request(ValidationResponse { detail })),
        }
    }

    fn kind(
        input: &Value,
        location: [&'static str; 2],
    ) -> Result<PermissionEntity, ValidationIssue> {
        input
            .as_str()
            .and_then(PermissionEntity::from_wire)
            .ok_or_else(|| {
                let [first, second, third] = PermissionEntity::ALL.map(PermissionEntity::as_wire);
                ValidationIssue::enum_value(
                    location,
                    input.clone(),
                    format!("'{first}', '{second}' or '{third}'"),
                )
            })
    }
}
