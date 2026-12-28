use std::future::Future;

use anyhow::Result;
use uuid::Uuid;

use crate::entities::identity::{Agent, AgentType, UserRole};
use crate::entities::repositories::{
    CredentialStatus, Repository, RepositoryCredential, RepositoryCredentials, RepositoryTag,
    TagSummary,
};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::pagination::{Page, PageRequest, Paged, SortOrder};

pub struct CatalogRow {
    pub repository: Repository,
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
    pub child_unit_count: Option<SortOrder>,
}

pub struct TagFilter {
    pub branch: Option<String>,
    pub releases_only: bool,
    pub search: String,
}

pub struct RepositoryBranchRead<T> {
    pub branch_exists: bool,
    pub data: T,
}

pub trait RepositoryCatalog: Send + Sync {
    fn block_creation(
        &self,
        uuid: Uuid,
        blocked: bool,
    ) -> impl Future<Output = Result<bool>> + Send;
    fn find(&self, uuid: Uuid) -> impl Future<Output = Result<Option<CatalogRow>>> + Send;
    fn list(
        &self,
        filter: &RepositoryFilter,
        page: Page,
    ) -> impl Future<Output = Result<Paged<CatalogRow>>> + Send;
}

pub trait RepositoryTags: Send + Sync {
    fn tags(
        &self,
        uuid: Uuid,
        filter: &TagFilter,
        page: Page,
    ) -> impl Future<Output = Result<Option<RepositoryBranchRead<Paged<TagSummary>>>>> + Send;
    fn tag(
        &self,
        repo_uuid: Uuid,
        tag_uuid: Uuid,
    ) -> impl Future<Output = Result<Option<RepositoryTag>>> + Send;
    fn latest_release(
        &self,
        repo_uuid: Uuid,
        branch: &str,
        asset_name: &str,
    ) -> impl Future<Output = Result<Option<RepositoryTag>>> + Send;
    fn asset_names(
        &self,
        repo_uuid: Uuid,
        branch: &str,
        tag_uuid: Option<Uuid>,
    ) -> impl Future<Output = Result<Option<RepositoryBranchRead<Vec<String>>>>> + Send;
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

pub struct ReadRepository<C>(pub C);
pub struct ListRepositoryTags<C>(pub C);
pub struct ListFirmwareAssets<C>(pub C);
pub struct RemoveRepository<C>(pub C);

pub struct ReadRepositoryCredentials<C, V> {
    pub catalog: C,
    pub credentials: V,
}

pub fn require_branch(repo: &Repository, branch: &str) -> Result<(), Fault> {
    if !repo.branches.iter().any(|name| name == branch) {
        return Err(branch_not_found(branch));
    }
    Ok(())
}

fn branch_not_found(branch: &str) -> Fault {
    Fault::git_invalid(
        ErrorCode::GitRepoBranchNotFound,
        format!("Branch '{branch}' is not in the repository"),
    )
}

impl<T> RepositoryBranchRead<T> {
    fn for_branch(self, branch: Option<&str>) -> Result<T, Fault> {
        if let Some(branch) = branch
            && !self.branch_exists
        {
            return Err(branch_not_found(branch));
        }
        Ok(self.data)
    }
}

pub struct SetCreationPolicy<'a, C>(pub &'a C);
impl<C: RepositoryCatalog> SetCreationPolicy<'_, C> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        blocked: bool,
    ) -> Result<(), ApplicationError> {
        Authorization(agent).user(UserRole::Admin)?;
        self.0
            .block_creation(uuid, blocked)
            .await?
            .then_some(())
            .ok_or_else(repository_not_found)?;
        Ok(())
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

impl<C: RepositoryTags> ListRepositoryTags<C> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        filter: &TagFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<TagSummary>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        Authorization(agent).require(&[AgentType::User])?;
        Ok(self
            .0
            .tags(uuid, filter, page)
            .await?
            .ok_or_else(repository_not_found)?
            .for_branch(filter.branch.as_deref())?)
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

impl<C: RepositoryTags> ListFirmwareAssets<C> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        branch: &str,
        tag_uuid: Option<Uuid>,
    ) -> Result<Vec<String>, ApplicationError> {
        Authorization(agent).require(&[AgentType::User])?;
        Ok(self
            .0
            .asset_names(uuid, branch, tag_uuid)
            .await?
            .ok_or_else(repository_not_found)?
            .for_branch(Some(branch))?)
    }
}

impl<C: RepositoryRemovals> RemoveRepository<C> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<(), ApplicationError> {
        let authorization = Authorization(agent);
        authorization.require(&[AgentType::User])?;
        let mut removal = self
            .0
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
