use std::future::Future;

use anyhow::{Context, Result};
use serde::Serialize;
use uuid::Uuid;

use crate::entities::devices::firmware::{FirmwareRevision, FirmwareVersion};
use crate::entities::identity::{Agent, AgentType, UserRole};
use crate::entities::repositories::{
    CredentialStatus, FirmwarePlatform, FirmwareReleases, Repository, RepositoryCredential,
    RepositoryCredentials,
};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::pagination::{Page, PageRequest, Paged, SortOrder};

pub struct RepositoryDetails {
    pub repository: Repository,
    pub releases_data: Option<String>,
    pub branches: Vec<String>,
    pub child_unit_count: i64,
}

pub struct CatalogRow {
    pub repository: Repository,
    pub releases_data: Option<String>,
    pub child_unit_count: i64,
}

pub struct RepositoryFilter {
    pub uuids: Vec<Uuid>,
    pub creator_uuid: Option<Uuid>,
    pub public: Option<bool>,
    pub has_manifest: Option<bool>,
    pub search: String,
    pub creation: SortOrder,
    pub update: SortOrder,
    pub url: Option<SortOrder>,
}

pub struct BranchFilter {
    pub branch: String,
    pub only_tag: bool,
    pub search: String,
}

#[derive(Serialize)]
pub struct CommitSummary {
    pub commit: String,
    pub summary: String,
    pub tag: Option<String>,
}

pub trait RepositoryCatalog: Send + Sync {
    fn find(&self, uuid: Uuid) -> impl Future<Output = Result<Option<CatalogRow>>> + Send;
    fn list(
        &self,
        filter: &RepositoryFilter,
        page: Page,
    ) -> impl Future<Output = Result<Paged<CatalogRow>>> + Send;
    fn firmware_releases(
        &self,
        row: &CatalogRow,
    ) -> Result<Option<FirmwareReleases>, ApplicationError>;
}

pub trait RepositoryWorktrees: Send + Sync {
    fn cached_branches(&self, uuid: Uuid) -> impl Future<Output = Result<Vec<String>>> + Send;
    fn commits(
        &self,
        repo: &Repository,
        filter: &BranchFilter,
        page: Page,
    ) -> impl Future<Output = Result<Paged<CommitSummary>, ApplicationError>> + Send;
    fn commit_tag(
        &self,
        repo: &Repository,
        branch: Option<&str>,
        commit: &str,
    ) -> impl Future<Output = Result<Option<String>, ApplicationError>> + Send;
    fn latest_tag(
        &self,
        repo: &Repository,
        branch: Option<&str>,
    ) -> impl Future<Output = Result<Option<String>, ApplicationError>> + Send;
    fn evict(&self, uuid: Uuid) -> impl Future<Output = Result<()>> + Send;
    fn select_firmware(
        &self,
        repo: &Repository,
        revision: &FirmwareRevision<'_>,
    ) -> impl Future<Output = Result<FirmwareVersion, ApplicationError>> + Send;
}

pub trait RepositoryRemovals: Send + Sync {
    type Pending: PendingRepositoryRemoval;

    fn lock_for_removal(
        &self,
        uuid: Uuid,
    ) -> impl Future<Output = Result<Option<Self::Pending>>> + Send;
}

pub trait PendingRepositoryRemoval: Send {
    fn creator(&self) -> Option<Uuid>;
    fn contains_units(&mut self) -> impl Future<Output = Result<bool>> + Send;
    fn stage_delete(&mut self) -> impl Future<Output = Result<()>> + Send;
    fn commit(self) -> impl Future<Output = Result<()>> + Send;
}

pub trait GitRuntime: Send + Sync {
    fn http_timeout(&self) -> impl Future<Output = Result<f64>> + Send;
}

pub trait RepositoryCredentialVault: Send + Sync {
    fn open(&self, encrypted: Option<&str>) -> Result<RepositoryCredentials, ApplicationError>;
    fn seal(&self, entries: &RepositoryCredentials) -> Result<String, ApplicationError>;
}

pub(crate) fn require_repository_credentials(
    vault: &impl RepositoryCredentialVault,
    repo: &Repository,
    user: Uuid,
) -> Result<(), ApplicationError> {
    if repo.is_public_repository {
        return Ok(());
    }
    let entries = vault.open(repo.cipher_credentials_private_repository.as_deref())?;
    if entries.is_empty() {
        return Err(Fault::forbidden(
            ErrorCode::AccessRepoNoCredentials,
            "This Repo has no Credentials",
        )
        .into());
    }
    let entry = entries.get(user).ok_or_else(|| {
        Fault::forbidden(
            ErrorCode::AccessNoPlatformCredentials,
            "This User has no external Platform Credentials for operation with Repo",
        )
    })?;
    if entry.status != CredentialStatus::Valid {
        return Err(credentials_denied(entry.status).into());
    }
    Ok(())
}

fn credentials_denied(status: CredentialStatus) -> Fault {
    Fault::forbidden(
        ErrorCode::AccessPlatformCredentialsStatus,
        format!("Status Credentials external Platform: {}", status.as_ref()),
    )
}

pub struct DescribeRepository<C, W> {
    pub catalog: C,
    pub worktrees: W,
}

pub struct ReadRepository<C>(pub C);

pub struct ListRepositories<C, W> {
    pub catalog: C,
    pub worktrees: W,
}

pub struct ListRepositoryCommits<C, W> {
    pub catalog: C,
    pub worktrees: W,
}

pub struct ReadRepositoryCredentials<C, V> {
    pub catalog: C,
    pub credentials: V,
}

pub struct ListFirmwarePlatforms<C, W> {
    pub catalog: C,
    pub worktrees: W,
}

pub struct RemoveRepository<C, W> {
    pub catalog: C,
    pub worktrees: W,
}

pub struct ReleaseSelection<'a> {
    pub tag: Option<&'a str>,
    pub commit: Option<&'a str>,
    pub branch: Option<&'a str>,
}

impl<C: RepositoryCatalog, W: RepositoryWorktrees> DescribeRepository<C, W> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<RepositoryDetails, ApplicationError> {
        let row = ReadRepository::<C>::read(&self.catalog, agent, uuid).await?;
        Ok(RepositoryDetails::read(row, &self.worktrees).await)
    }
}

impl<C: RepositoryCatalog> ReadRepository<C> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<CatalogRow, ApplicationError> {
        Self::read(&self.0, agent, uuid).await
    }

    async fn read(catalog: &C, agent: &Agent, uuid: Uuid) -> Result<CatalogRow, ApplicationError> {
        let auth = Authorization(agent);
        auth.require(&[AgentType::Bot, AgentType::User])?;
        let row = CatalogRow::found(catalog.find(uuid).await?)?;
        auth.view_repository(&row.repository)?;
        Ok(row)
    }
}

pub struct ListRepositoryRows;

impl ListRepositoryRows {
    pub async fn execute(
        catalog: &impl RepositoryCatalog,
        agent: &Agent,
        mut filter: RepositoryFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<CatalogRow>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        Authorization(agent).require(&[AgentType::Bot, AgentType::User])?;
        if matches!(agent, Agent::Bot) {
            filter.public = Some(true);
        }
        Ok(catalog.list(&filter, page).await?)
    }
}

impl<C: RepositoryCatalog, W: RepositoryWorktrees> ListRepositories<C, W> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: RepositoryFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<RepositoryDetails>, ApplicationError> {
        let rows =
            ListRepositoryRows::execute(&self.catalog, agent, filter, pagination, maximum).await?;
        let mut items = Vec::with_capacity(rows.items.len());
        for row in rows.items {
            items.push(RepositoryDetails::read(row, &self.worktrees).await);
        }
        Ok(Paged {
            total_count: rows.total_count,
            items,
        })
    }
}

impl<C: RepositoryCatalog, W: RepositoryWorktrees> ListRepositoryCommits<C, W> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        filter: &BranchFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<CommitSummary>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        Authorization(agent).require(&[AgentType::User])?;
        let row = CatalogRow::found(self.catalog.find(uuid).await?)?;
        Authorization(agent).view_repository(&row.repository)?;
        self.worktrees.commits(&row.repository, filter, page).await
    }
}

impl<C: RepositoryCatalog, V: RepositoryCredentialVault> ReadRepositoryCredentials<C, V> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<Option<RepositoryCredential>, ApplicationError> {
        let user = Authorization(agent).user(UserRole::User)?;
        let row = CatalogRow::found(self.catalog.find(uuid).await?)?;
        if row.repository.is_public_repository {
            return Err(
                Fault::repo_invalid(ErrorCode::RepoPublic, "This Repository is Public").into(),
            );
        }
        let credentials = self.credentials.open(
            row.repository
                .cipher_credentials_private_repository
                .as_deref(),
        )?;
        Ok(credentials.for_user(user.uuid))
    }
}

impl<C: RepositoryCatalog, W: RepositoryWorktrees> ListFirmwarePlatforms<C, W> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        selection: ReleaseSelection<'_>,
    ) -> Result<Vec<FirmwarePlatform>, ApplicationError> {
        Authorization(agent).require(&[AgentType::User])?;
        let row = CatalogRow::found(self.catalog.find(uuid).await?)?;
        Authorization(agent).view_repository(&row.repository)?;
        let Some(mut releases) = self.catalog.firmware_releases(&row)? else {
            return Ok(Vec::new());
        };
        let repo = row.repository;
        if let Some(tag) = selection.tag.filter(|tag| !tag.is_empty()) {
            return Ok(releases.shift_remove(tag).unwrap_or_default());
        }
        let tag = if let Some(commit) = selection.commit.filter(|commit| !commit.is_empty()) {
            let Some(tag) = self
                .worktrees
                .commit_tag(&repo, selection.branch, commit)
                .await?
            else {
                return Ok(Vec::new());
            };
            tag
        } else {
            self.worktrees
                .latest_tag(&repo, selection.branch)
                .await?
                .ok_or_else(|| {
                    Fault::git_invalid(
                        ErrorCode::GitRepoVersionMissing,
                        "Version is missing: The tags are not in the repository",
                    )
                })?
        };
        Ok(releases
            .shift_remove(&tag)
            .context("Missing release data for the selected tag")?)
    }
}

impl RepositoryDetails {
    pub(crate) async fn read(row: CatalogRow, worktrees: &impl RepositoryWorktrees) -> Self {
        let branches = worktrees
            .cached_branches(row.repository.uuid)
            .await
            .unwrap_or_default();
        Self {
            repository: row.repository,
            releases_data: row.releases_data,
            child_unit_count: row.child_unit_count,
            branches,
        }
    }
}

impl<C: RepositoryRemovals, W: RepositoryWorktrees> RemoveRepository<C, W> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<(), ApplicationError> {
        let authorization = Authorization(agent);
        authorization.require(&[AgentType::User])?;
        let mut removal = self
            .catalog
            .lock_for_removal(uuid)
            .await?
            .ok_or_else(repository_not_found)?;
        authorization.check_creator(removal.creator(), "Repo")?;
        if removal.contains_units().await? {
            return Err(
                Fault::repo_invalid(ErrorCode::RepoHasUnits, "Repo still has units").into(),
            );
        }
        removal.stage_delete().await?;
        self.worktrees.evict(uuid).await?;
        removal.commit().await?;
        Ok(())
    }
}

impl CatalogRow {
    fn found(row: Option<Self>) -> Result<Self, Fault> {
        row.ok_or_else(repository_not_found)
    }
}

pub(super) fn repository_not_found() -> Fault {
    Fault::invalid(ErrorCode::RepoNotFound, "Repo does not exist")
}
pub mod mutation;
