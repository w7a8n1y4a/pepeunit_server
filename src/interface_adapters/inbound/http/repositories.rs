use std::sync::{Arc, atomic::Ordering};

use axum::{
    Json, Router,
    extract::{Path, RawQuery, State},
    http::StatusCode,
    response::Response,
    routing::get,
};
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use super::validation::utc_timestamp;
use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only,
    private_json, session,
};
use crate::entities::devices::manifest::ManifestSearch;
use crate::entities::repositories::{
    GitPlatform, RepoStatus, RepositoryAddress, RepositoryReleaseSummary, TagSummary,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::pagination::{PageRequest, SortOrder};
use crate::use_cases::repositories::{
    CatalogRow, ListFirmwareAssets, ListRepositoryRows, ListRepositoryTags, ReadRepository,
    ReadRepositoryCredentials, RemoveRepository, RepositoryCatalog, RepositoryCredentialVault,
    RepositoryFilter, RepositoryRemovals, RepositoryTags, TagFilter,
};

pub struct RepositoriesApi<R, T, V> {
    pub identity: ResolveAgent<T, R>,
    pub read: ReadRepository<R>,
    pub tags: ListRepositoryTags<R>,
    pub credentials: ReadRepositoryCredentials<R, V>,
    pub assets: ListFirmwareAssets<R>,
    pub remove: RemoveRepository<R>,
    pub instance: Arc<PublishedView>,
}

#[derive(Serialize)]
pub(super) struct RepositoryResponse {
    uuid: Uuid,
    icon_uuid: Uuid,
    platform: GitPlatform,
    repository_url: String,
    is_public_repository: bool,
    is_creation_blocked: bool,
    is_have_front_unit_yml: bool,
    front_unit_yml_search: Option<ManifestSearch>,
    latest_release: Option<RepositoryReleaseSummary>,
    sync_status: Option<RepoStatus>,
    sync_error: Option<String>,
    sync_last_datetime: Option<String>,
    create_datetime: String,
    last_update_datetime: String,
    creator_uuid: Option<Uuid>,
    child_unit_count: i64,
    branches: Vec<String>,
}

#[derive(Serialize)]
struct RepositoriesResponse {
    count: i64,
    repos: Vec<RepositoryResponse>,
}

#[derive(Serialize)]
struct TagsResponse {
    count: i64,
    tags: Vec<TagSummary>,
}

impl From<CatalogRow> for RepositoryResponse {
    fn from(details: CatalogRow) -> Self {
        let repo = details.repository;
        Self {
            uuid: repo.uuid,
            icon_uuid: repo.icon_uuid,
            platform: repo.platform,
            repository_url: RepositoryAddress::published(repo.repository_url).unwrap_or_default(),
            is_public_repository: repo.is_public_repository,
            is_creation_blocked: repo.is_creation_blocked,
            is_have_front_unit_yml: repo.is_have_front_unit_yml,
            front_unit_yml_search: repo.front_unit_yml_search,
            latest_release: repo.latest_release,
            sync_status: repo.sync_status,
            sync_error: repo.sync_error,
            sync_last_datetime: repo.sync_last_datetime.map(utc_timestamp),
            create_datetime: utc_timestamp(repo.create_datetime),
            last_update_datetime: utc_timestamp(repo.last_update_datetime),
            creator_uuid: repo.creator_uuid,
            child_unit_count: details.child_unit_count,
            branches: repo.branches,
        }
    }
}

impl<R, T, V> RepositoriesApi<R, T, V>
where
    R: RepositoryCatalog + RepositoryTags + RepositoryRemovals + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    V: RepositoryCredentialVault + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(&format!("{prefix}/repos"), get(Self::list).head(get_only))
            .route(
                &format!("{prefix}/repos/{{uuid}}"),
                get(Self::read)
                    .patch(Self::policy)
                    .delete(Self::remove)
                    .head(get_only),
            )
            .route(
                &format!("{prefix}/repos/{{uuid}}/tags"),
                get(Self::tags).head(get_only),
            )
            .route(
                &format!("{prefix}/repos/{{uuid}}/credentials"),
                get(Self::credentials).head(get_only),
            )
            .route(
                &format!("{prefix}/repos/{{uuid}}/assets"),
                get(Self::assets).head(get_only),
            )
            .with_state(Arc::new(self))
    }

    async fn policy(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        body: axum::body::Bytes,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let fields = ValidationIssue::object(ValidationIssue::body(&headers, &body)?)
            .map_err(ValidationIssue::into_request)?;
        const KEY: &str = "is_creation_blocked";
        ValidationIssue::required_field(&fields, KEY).map_err(ValidationIssue::into_request)?;
        let blocked = ValidationIssue::optional_boolean(&fields, KEY)
            .map_err(ValidationIssue::into_request)?
            .ok_or(ApiError::MalformedBody)?;
        crate::use_cases::repositories::SetCreationPolicy(&api.read.0)
            .execute(&identity.agent, uuid, blocked)
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn read(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<RepositoryResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let response = api.read.execute(&identity.agent, uuid).await?;
        Ok(Json(response.into()))
    }

    async fn remove(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        api.remove.execute(&identity.agent, uuid).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<Json<RepositoriesResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = RepositoryQuery::parse(query.as_deref())?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let result =
            ListRepositoryRows::execute(&api.read.0, &identity.agent, filter, page, maximum)
                .await?;
        Ok(Json(RepositoriesResponse {
            count: result.total_count,
            repos: result
                .items
                .into_iter()
                .map(RepositoryResponse::from)
                .collect(),
        }))
    }

    async fn tags(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        RawQuery(query): RawQuery,
    ) -> Result<Json<TagsResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = RepositoryQuery::tags(query.as_deref())?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let result = api
            .tags
            .execute(&identity.agent, uuid, &filter, page, maximum)
            .await?;
        Ok(Json(TagsResponse {
            count: result.total_count,
            tags: result.items,
        }))
    }

    async fn credentials(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        Ok(private_json(
            api.credentials.execute(&identity.agent, uuid).await?,
        ))
    }

    async fn assets(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        RawQuery(query): RawQuery,
    ) -> Result<Json<Vec<String>>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let query = Query::new(query.as_deref());
        let branch = query.one("repo_branch").ok_or_else(|| {
            ValidationIssue::missing(["query", "repo_branch"], Value::Null).into_request()
        })?;
        let tag_uuid = query
            .one("repository_tag_uuid")
            .map(|value| ValidationIssue::uuid("query", "repository_tag_uuid", value))
            .transpose()
            .map_err(ValidationIssue::into_request)?;
        Ok(Json(
            api.assets
                .execute(&identity.agent, uuid, branch, tag_uuid)
                .await?,
        ))
    }
}

struct RepositoryQuery;

impl RepositoryQuery {
    const UUIDS: &str = "uuids";
    const CREATOR: &str = "creator_uuid";
    const PUBLIC: &str = "is_public_repository";
    const HAS_MANIFEST: &str = "is_have_front_unit_yml";
    const SEARCH: &str = "search_string";
    const BY_CREATE_DATE: &str = "order_by_create_date";
    const BY_UPDATE: &str = "order_by_last_update";
    const BY_URL: &str = "order_by_repository_url";
    const BY_CHILD_UNITS: &str = "order_by_child_unit_count";
    const BRANCH: &str = "repo_branch";

    fn parse(query: Option<&str>) -> Result<(RepositoryFilter, PageRequest), ApiError> {
        let query = Query::new(query);
        let mut detail = Vec::new();
        let page = query.page(&mut detail);
        let filter = RepositoryFilter {
            uuids: query.uuids(Self::UUIDS, &mut detail),
            creator_uuid: query.uuid(Self::CREATOR, &mut detail),
            public: query.boolean(Self::PUBLIC, &mut detail),
            has_manifest: query.boolean(Self::HAS_MANIFEST, &mut detail),
            search: query.one(Self::SEARCH).unwrap_or_default().to_owned(),
            creation: query
                .order(Self::BY_CREATE_DATE, &mut detail)
                .unwrap_or(SortOrder::Descending),
            update: query
                .order(Self::BY_UPDATE, &mut detail)
                .unwrap_or(SortOrder::Descending),
            url: query.order(Self::BY_URL, &mut detail),
            child_unit_count: query.order(Self::BY_CHILD_UNITS, &mut detail),
        };
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        Ok((filter, page))
    }

    fn tags(query: Option<&str>) -> Result<(TagFilter, PageRequest), ApiError> {
        let query = Query::new(query);
        let mut detail = Vec::new();
        let page = query.page(&mut detail);
        let releases_only = query
            .boolean("releases_only", &mut detail)
            .unwrap_or_default();
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        Ok((
            TagFilter {
                branch: query.one(Self::BRANCH).map(str::to_owned),
                releases_only,
                search: query.one(Self::SEARCH).unwrap_or_default().to_owned(),
            },
            page,
        ))
    }
}
