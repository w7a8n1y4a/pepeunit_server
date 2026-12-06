use std::sync::{Arc, atomic::Ordering};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    routing::get,
};
use serde::Serialize;
use uuid::Uuid;

use super::validation::legacy_timestamp;
use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only,
    session,
};
use crate::entities::identity::{UserRole, UserStatus, accounts::UserProfile};
use crate::use_cases::identity::accounts::{
    ChangeLogin, ListUsers, ReadUser, UserFilter, UserProfiles,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::pagination::{PageRequest, SortOrder};

pub struct UsersApi<R, T> {
    pub identity: ResolveAgent<T, R>,
    pub read: ReadUser<R>,
    pub list: ListUsers<R>,
    pub change_login: ChangeLogin<R>,
    pub instance: Arc<PublishedView>,
}

#[derive(Serialize)]
pub(super) struct UserResponse {
    uuid: Uuid,
    icon_uuid: Uuid,
    role: UserRole,
    status: UserStatus,
    login: Option<String>,
    public_key: String,
    hash_public_key: String,
    grafana_org_name: Uuid,
    grafana_org_id: Option<String>,
    create_datetime: String,
}

#[derive(Serialize)]
struct UsersResponse {
    count: i64,
    users: Vec<UserResponse>,
}

impl From<UserProfile> for UserResponse {
    fn from(profile: UserProfile) -> Self {
        Self {
            uuid: profile.uuid,
            icon_uuid: profile.icon_uuid,
            role: profile.role,
            status: profile.status,
            login: profile.login,
            public_key: profile.public_key,
            hash_public_key: profile.hash_public_key,
            grafana_org_name: profile.grafana_org_name,
            grafana_org_id: profile.grafana_org_id,
            create_datetime: legacy_timestamp(profile.create_datetime),
        }
    }
}

impl<R: UserProfiles + AgentAccounts + 'static, T: AgentTokens + 'static> UsersApi<R, T> {
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(&format!("{prefix}/users"), get(Self::list).head(get_only))
            .route(
                &format!("{prefix}/users/{{uuid}}"),
                get(Self::read).patch(Self::update).head(get_only),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn read(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<UserResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        Ok(Json(api.read.execute(&identity.agent, uuid).await?.into()))
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<Json<UsersResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = UserQuery::parse(query.as_deref())?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let result = api
            .list
            .execute(&identity.agent, filter, page, maximum)
            .await?;
        Ok(Json(UsersResponse {
            count: result.total_count,
            users: result.items.into_iter().map(UserResponse::from).collect(),
        }))
    }

    async fn update(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: Bytes,
    ) -> Result<Json<UserResponse>, ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let login = ValidationIssue::optional_string(body, "login")?;
        Ok(Json(
            api.change_login
                .execute(&identity.agent, login.as_deref())
                .await?
                .into(),
        ))
    }
}

struct UserQuery;

impl UserQuery {
    const UUIDS: &str = "uuids";
    const SEARCH: &str = "search_string";
    const ROLE: &str = "role";
    const STATUS: &str = "status";
    const ORDER: &str = "order_by_create_date";

    fn parse(query: Option<&str>) -> Result<(UserFilter, PageRequest), ApiError> {
        let query = Query::new(query);
        let mut detail = Vec::new();
        let page = query.page(&mut detail);
        let order = query
            .order(Self::ORDER, &mut detail)
            .unwrap_or(SortOrder::Descending);
        let uuids = query.uuids(Self::UUIDS, &mut detail);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let roles = query.values_or(
            Self::ROLE,
            [UserRole::User, UserRole::Admin, UserRole::Owner].map(UserRole::as_wire),
        );
        let statuses = query.values_or(
            Self::STATUS,
            [UserStatus::Active, UserStatus::Blocked].map(UserStatus::as_wire),
        );
        let search = query.one(Self::SEARCH).unwrap_or_default().to_owned();
        Ok((
            UserFilter {
                uuids,
                search,
                roles,
                statuses,
                order,
            },
            page,
        ))
    }
}
