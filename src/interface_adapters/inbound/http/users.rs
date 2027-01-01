use std::sync::{Arc, atomic::Ordering};

use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    response::Response,
    routing::get,
};
use serde::Serialize;
use uuid::Uuid;

use super::validation::utc_timestamp;
use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only,
    private_json, session,
};
use crate::entities::identity::{UserRole, UserStatus, accounts::UserProfile};
use crate::use_cases::identity::accounts::{
    ChangeProfile, ListUsers, ListedBalance, ProfileChanges, ReadUser, UserFilter, UserProfiles,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::pagination::{PageRequest, SortOrder};

pub struct UsersApi<R, T> {
    pub identity: ResolveAgent<T, R>,
    pub read: ReadUser<R>,
    pub list: ListUsers<R>,
    pub change_profile: ChangeProfile<R>,
    pub instance: Arc<PublishedView>,
}

#[derive(Serialize)]
pub(super) struct UserResponse {
    uuid: Uuid,
    icon_uuid: Uuid,
    role: UserRole,
    status: UserStatus,
    login: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    language: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    time_zone: Option<i16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    font: Option<String>,
    public_key: String,
    hash_public_key: String,
    create_datetime: String,
}

#[derive(Serialize)]
struct ListedUserResponse {
    #[serde(flatten)]
    profile: UserResponse,
    #[serde(flatten)]
    balance: Option<ListedBalance>,
}

#[derive(Serialize)]
struct UsersResponse {
    count: i64,
    users: Vec<ListedUserResponse>,
}

impl From<UserProfile> for UserResponse {
    fn from(profile: UserProfile) -> Self {
        Self {
            language: None,
            time_zone: None,
            font: None,
            ..Self::details(profile)
        }
    }
}

impl UserResponse {
    fn details(profile: UserProfile) -> Self {
        Self {
            uuid: profile.uuid,
            icon_uuid: profile.icon_uuid,
            role: profile.role,
            status: profile.status,
            login: profile.login,
            language: profile.language,
            time_zone: profile.time_zone,
            font: profile.font,
            public_key: profile.public_key,
            hash_public_key: profile.hash_public_key,
            create_datetime: utc_timestamp(profile.create_datetime),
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
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let profile = api.read.execute(&identity.agent, uuid).await?;
        Ok(private_json(UserResponse::details(profile)))
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = UserQuery::parse(query.as_deref())?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let result = api
            .list
            .execute(&identity.agent, filter, page, maximum)
            .await?;
        Ok(private_json(UsersResponse {
            count: result.total_count,
            users: result
                .items
                .into_iter()
                .map(|item| ListedUserResponse {
                    profile: item.profile.into(),
                    balance: item.balance,
                })
                .collect(),
        }))
    }

    async fn update(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<Response, ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let fields = ValidationIssue::object(body).map_err(ValidationIssue::into_request)?;
        let time_zone = fields
            .get("time_zone")
            .filter(|value| !value.is_null())
            .map(|value| {
                value
                    .as_i64()
                    .and_then(|offset| i16::try_from(offset).ok())
                    .ok_or_else(|| {
                        ValidationIssue::new(
                            "int_type",
                            ["body", "time_zone"],
                            "Expected an integer UTC offset in minutes",
                            value.clone(),
                        )
                        .into_request()
                    })
            })
            .transpose()?;
        let changes = ProfileChanges {
            login: ValidationIssue::optional_text(&fields, "login")
                .map_err(ValidationIssue::into_request)?,
            language: ValidationIssue::optional_text(&fields, "language")
                .map_err(ValidationIssue::into_request)?,
            time_zone,
            font: ValidationIssue::optional_text(&fields, "font")
                .map_err(ValidationIssue::into_request)?,
        };
        let profile = api
            .change_profile
            .execute(&identity.agent, uuid, changes)
            .await?;
        Ok(private_json(UserResponse::details(profile)))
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
