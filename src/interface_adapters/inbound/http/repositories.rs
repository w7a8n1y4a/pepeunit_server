use std::sync::{Arc, atomic::Ordering};

use axum::{
    Json, Router,
    extract::{Path, RawQuery, State},
    http::{HeaderMap, StatusCode},
    routing::get,
};
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use super::validation::legacy_timestamp;
use super::{
    ApiError, PublishedView, Query, ValidationIssue, ValidationResponse, get_only, session,
};
use crate::entities::devices::manifest::ManifestSearch;
use crate::entities::repositories::{
    FirmwarePlatform, GitPlatform, RepoStatus, RepositoryCredential,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::pagination::{PageRequest, SortOrder};
use crate::use_cases::repositories::{
    BranchFilter, CommitSummary, DescribeRepository, ListFirmwarePlatforms, ListRepositories,
    ListRepositoryCommits, ReadRepositoryCredentials, ReleaseSelection, RemoveRepository,
    RepositoryCatalog, RepositoryCredentialVault, RepositoryDetails, RepositoryFilter,
    RepositoryRemovals, RepositoryWorktrees,
};

pub struct RepositoriesApi<R, T, W, V> {
    pub identity: ResolveAgent<T, R>,
    pub describe: DescribeRepository<R, W>,
    pub list: ListRepositories<R, W>,
    pub commits: ListRepositoryCommits<R, W>,
    pub credentials: ReadRepositoryCredentials<R, V>,
    pub platforms: ListFirmwarePlatforms<R, W>,
    pub remove: RemoveRepository<R, W>,
    pub instance: Arc<PublishedView>,
}

#[derive(Serialize)]
pub(super) struct RepositoryResponse {
    uuid: Uuid,
    icon_uuid: Uuid,
    platform: GitPlatform,
    repository_url: String,
    is_public_repository: bool,
    releases_data: Option<String>,
    local_repository_size: i32,
    is_have_front_unit_yml: bool,
    front_unit_yml_search: Option<ManifestSearch>,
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
struct CommitsResponse {
    count: i64,
    commits: Vec<CommitSummary>,
}

impl From<RepositoryDetails> for RepositoryResponse {
    fn from(details: RepositoryDetails) -> Self {
        let repo = details.repository;
        Self {
            uuid: repo.uuid,
            icon_uuid: repo.icon_uuid,
            platform: repo.platform,
            repository_url: repo.repository_url,
            is_public_repository: repo.is_public_repository,
            releases_data: details.releases_data,
            local_repository_size: repo.local_repository_size,
            is_have_front_unit_yml: repo.is_have_front_unit_yml,
            front_unit_yml_search: repo.front_unit_yml_search,
            sync_status: repo.sync_status,
            sync_error: repo.sync_error,
            sync_last_datetime: repo.sync_last_datetime.map(legacy_timestamp),
            create_datetime: legacy_timestamp(repo.create_datetime),
            last_update_datetime: legacy_timestamp(repo.last_update_datetime),
            creator_uuid: repo.creator_uuid,
            child_unit_count: details.child_unit_count,
            branches: details.branches,
        }
    }
}

impl<R, T, W, V> RepositoriesApi<R, T, W, V>
where
    R: RepositoryCatalog + RepositoryRemovals + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    W: RepositoryWorktrees + 'static,
    V: RepositoryCredentialVault + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(&format!("{prefix}/repo"), get(Self::list).head(get_only))
            .route(
                &format!("{prefix}/repo/{{uuid}}"),
                get(Self::describe).delete(Self::remove).head(get_only),
            )
            .route(
                &format!("{prefix}/repo/branch_commits/{{uuid}}"),
                get(Self::commits).head(get_only),
            )
            .route(
                &format!("{prefix}/repo/get_credentials/{{uuid}}"),
                get(Self::credentials).head(get_only),
            )
            .route(
                &format!("{prefix}/repo/available_platforms/{{uuid}}"),
                get(Self::platforms).head(get_only),
            )
            .with_state(Arc::new(self))
    }

    async fn describe(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path(uuid): Path<String>,
    ) -> Result<Json<RepositoryResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let response = api.describe.execute(&identity.agent, uuid).await?;
        Ok(Json(response.into()))
    }

    async fn remove(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        api.remove.execute(&identity.agent, uuid).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        RawQuery(query): RawQuery,
    ) -> Result<Json<RepositoriesResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = RepositoryQuery::parse(query.as_deref())?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let result = api
            .list
            .execute(&identity.agent, filter, page, maximum)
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

    async fn commits(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path(uuid): Path<String>,
        RawQuery(query): RawQuery,
    ) -> Result<Json<CommitsResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = RepositoryQuery::branch(query.as_deref())?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let result = api
            .commits
            .execute(&identity.agent, uuid, &filter, page, maximum)
            .await?;
        Ok(Json(CommitsResponse {
            count: result.total_count,
            commits: result.items,
        }))
    }

    async fn credentials(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path(uuid): Path<String>,
    ) -> Result<Json<Option<RepositoryCredential>>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        Ok(Json(api.credentials.execute(&identity.agent, uuid).await?))
    }

    async fn platforms(
        State(api): State<Arc<Self>>,
        headers: HeaderMap,
        Path(uuid): Path<String>,
        RawQuery(query): RawQuery,
    ) -> Result<Json<Vec<FirmwarePlatform>>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let query = Query::new(query.as_deref());
        let selection = ReleaseSelection {
            tag: query.one("target_tag"),
            commit: query.one("target_commit"),
            branch: query.one("branch"),
        };
        Ok(Json(
            api.platforms
                .execute(&identity.agent, uuid, selection)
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
    const BRANCH: &str = "repo_branch";
    const ONLY_TAG: &str = "only_tag";
    const MAX_COMMITS_PER_REQUEST: i32 = 500;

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
        };
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        Ok((filter, page))
    }

    fn branch(query: Option<&str>) -> Result<(BranchFilter, PageRequest), ApiError> {
        let query = Query::new(query);
        let mut detail = Vec::new();
        let branch = query.one(Self::BRANCH).unwrap_or_else(|| {
            detail.push(ValidationIssue::missing(
                ["query", Self::BRANCH],
                Value::Null,
            ));
            ""
        });
        let only_tag = query
            .boolean(Self::ONLY_TAG, &mut detail)
            .unwrap_or_default();
        let page = query.bounded_page(Self::MAX_COMMITS_PER_REQUEST, &mut detail);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        Ok((
            BranchFilter {
                branch: branch.to_owned(),
                only_tag,
                search: query.one(Self::SEARCH).unwrap_or_default().to_owned(),
            },
            page,
        ))
    }
}
