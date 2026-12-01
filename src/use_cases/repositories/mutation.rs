use std::future::Future;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{NaiveDateTime, TimeDelta, Utc};
use indexmap::IndexMap;
use uuid::Uuid;

use super::{CatalogRow, RepositoryCatalog, RepositoryCredentialVault};
use crate::entities::devices::manifest::{Manifest, ManifestSearch};
use crate::entities::identity::icons::IconContent;
use crate::entities::identity::{Agent, AgentType, UserRole};
use crate::entities::instances::PublicRepository;
use crate::entities::repositories::{
    CredentialStatus, GitCredentials, GitPlatform, RepoStatus, Repository, RepositoryCredential,
    RepositoryCredentials,
};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault, FaultKind};
use crate::use_cases::federation::collection::DiscoveredRepositories;
use crate::use_cases::identity::{OwnerAccount, authorization::Authorization, icons::IconImages};

pub type ReleaseAssets = IndexMap<String, Vec<(String, String)>>;

pub struct RegisterRepositoryInput {
    pub platform: GitPlatform,
    pub repository_url: String,
    pub is_public_repository: bool,
    pub credentials: Option<GitCredentials>,
}

pub struct NewRepository {
    pub uuid: Uuid,
    pub creator: Uuid,
    pub platform: GitPlatform,
    pub url: String,
    pub public: bool,
    pub credentials: Option<String>,
    pub at: NaiveDateTime,
}

pub struct RepositorySyncLimits {
    pub minimum_seconds: i64,
    pub maximum_mebibytes: i32,
}

pub struct GitHostingSettings {
    pub timeout: Duration,
    pub connect_timeout: Duration,
    pub github: GitCredentials,
}

pub trait GitHostingRuntime: Send + Sync {
    fn git_hosting_settings(&self) -> impl Future<Output = Result<GitHostingSettings>> + Send;
}

pub struct RepositorySyncUpdate {
    pub releases: Option<String>,
    pub local_size: i32,
    pub has_manifest: bool,
    pub search: Option<ManifestSearch>,
}

pub enum SyncClaim {
    Started,
    Busy(NaiveDateTime),
    Missing,
}

pub trait RepositoryMutations: RepositoryCatalog {
    fn url_is_used(&self, url: &str) -> impl Future<Output = Result<bool>> + Send;
    fn insert_repository(
        &self,
        repo: NewRepository,
        icon: IconContent,
    ) -> impl Future<Output = Result<Option<Repository>>> + Send;
    fn put_credentials(
        &self,
        uuid: Uuid,
        before: Option<&str>,
        after: &str,
    ) -> impl Future<Output = Result<bool>> + Send;
    fn repository_sync_limits(&self) -> impl Future<Output = Result<RepositorySyncLimits>> + Send;
    fn claim_repository_sync(
        &self,
        uuid: Uuid,
        now: NaiveDateTime,
        cutoff: NaiveDateTime,
    ) -> impl Future<Output = Result<SyncClaim>> + Send;
    fn finish_repository_sync(
        &self,
        uuid: Uuid,
        started: NaiveDateTime,
        update: RepositorySyncUpdate,
        error: Option<String>,
    ) -> impl Future<Output = Result<()>> + Send;
    fn repository_ids(&self) -> impl Future<Output = Result<Vec<Uuid>>> + Send;
}

pub trait GitHosting: Send + Sync {
    fn validate_credentials(
        &self,
        platform: GitPlatform,
        url: &str,
        credentials: &GitCredentials,
    ) -> impl Future<Output = bool> + Send;
    fn remote_size(
        &self,
        repo: &Repository,
        credentials: Option<&GitCredentials>,
    ) -> impl Future<Output = Result<i64, ApplicationError>> + Send;
    fn releases(
        &self,
        repo: &Repository,
        credentials: Option<&GitCredentials>,
    ) -> impl Future<Output = Result<ReleaseAssets, ApplicationError>> + Send;
}

pub trait RepositoryFiles: Send + Sync {
    fn synchronize(
        &self,
        repo: &Repository,
        credentials: Option<&GitCredentials>,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;
    fn has_cache(&self, uuid: Uuid) -> impl Future<Output = Result<bool>> + Send;
    fn cached_size(&self, repo: &Repository) -> impl Future<Output = Result<i64>> + Send;
    fn discard_cache(&self, uuid: Uuid) -> impl Future<Output = Result<()>> + Send;
    fn front_commit(
        &self,
        repo: &Repository,
    ) -> impl Future<Output = Result<Option<String>, ApplicationError>> + Send;
    fn read_at(
        &self,
        repo: &Repository,
        commit: &str,
        path: &str,
    ) -> impl Future<Output = Result<Vec<u8>, ApplicationError>> + Send;
}

pub trait CommittedManifestReader: Send + Sync {
    fn parse(
        &self,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<Manifest, ApplicationError>> + Send;
}

#[derive(Clone, Copy)]
pub enum RepositoryJob {
    One { uuid: Uuid, requester: Option<Uuid> },
    Fleet,
}

pub trait RepositoryScheduler: Send + Sync {
    fn schedule(
        &self,
        creator: Uuid,
        job: RepositoryJob,
    ) -> impl Future<Output = Result<Uuid>> + Send;
}

pub struct RegisterGitRepository<R, P, V, I, D> {
    pub creation: CreateGitRepository<R, P, V, I>,
    pub dispatcher: D,
}

pub struct CreateGitRepository<R, P, V, I> {
    pub store: R,
    pub platforms: P,
    pub vault: V,
    pub images: I,
}

pub struct ImportPublicRepository<R, P, W, V, I, M> {
    pub creation: CreateGitRepository<R, P, V, I>,
    pub refresh: std::sync::Arc<RefreshRepository<R, P, W, V, M>>,
}

pub struct SaveRepositoryCredentials<R, P, V> {
    pub store: R,
    pub platforms: P,
    pub vault: V,
}

pub struct ScheduleRepositorySync<R, V, D> {
    pub store: R,
    pub vault: V,
    pub dispatcher: D,
}

pub struct ScheduleRepositoryFleetSync<D>(pub D);

pub struct RefreshRepository<R, P, W, V, M> {
    pub store: R,
    pub platforms: P,
    pub worktree: W,
    pub vault: V,
    pub manifests: M,
}

impl<
    R: RepositoryMutations,
    P: GitHosting,
    V: RepositoryCredentialVault,
    I: IconImages,
    D: RepositoryScheduler,
> RegisterGitRepository<R, P, V, I, D>
{
    pub async fn execute(
        &self,
        agent: &Agent,
        input: RegisterRepositoryInput,
    ) -> Result<CatalogRow, ApplicationError> {
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        let repository = self.creation.execute(creator, input).await?;
        self.dispatcher
            .schedule(
                creator,
                RepositoryJob::One {
                    uuid: repository.uuid,
                    requester: Some(creator),
                },
            )
            .await?;
        Ok(CatalogRow {
            repository,
            child_unit_count: 0,
        })
    }
}

impl<R, P, V, I> CreateGitRepository<R, P, V, I>
where
    R: RepositoryMutations,
    P: GitHosting,
    V: RepositoryCredentialVault,
    I: IconImages,
{
    async fn execute(
        &self,
        creator: Uuid,
        input: RegisterRepositoryInput,
    ) -> Result<Repository, ApplicationError> {
        if !input.repository_url.ends_with(".git")
            || !(input.repository_url.starts_with("https://")
                || input.repository_url.starts_with("http://"))
        {
            return Err(Fault::repo_invalid(ErrorCode::RepoUrlInvalid, "Repo URL is not correct check the .git at the end of the link and the correctness of https / http").into());
        }
        if !input.is_public_repository
            && input.credentials.as_ref().is_none_or(|credentials| {
                credentials.username.is_empty() || credentials.pat_token.is_empty()
            })
        {
            return Err(Fault::repo_invalid(
                ErrorCode::RepoCredentialsInvalid,
                "Credentials is not valid",
            )
            .into());
        }
        if self.store.url_is_used(&input.repository_url).await? {
            return Err(url_exists(&input.repository_url).into());
        }
        let at = Utc::now().naive_utc();
        let credentials = if input.is_public_repository {
            None
        } else {
            let credentials = input
                .credentials
                .context("Missing private repository credentials")?;
            if !self
                .platforms
                .validate_credentials(input.platform, &input.repository_url, &credentials)
                .await
            {
                return Err(credentials_denied(CredentialStatus::Error).into());
            }
            let mut entries = RepositoryCredentials::default();
            entries.set(
                creator,
                RepositoryCredential {
                    credentials,
                    status: CredentialStatus::Valid,
                },
            );
            Some(self.vault.seal(&entries)?)
        };
        let uuid = Uuid::new_v4();
        let icon = self.images.generate(input.repository_url.clone()).await?;
        Ok(self
            .store
            .insert_repository(
                NewRepository {
                    uuid,
                    creator,
                    platform: input.platform,
                    url: input.repository_url.clone(),
                    public: input.is_public_repository,
                    credentials,
                    at,
                },
                icon,
            )
            .await?
            .ok_or_else(|| url_exists(&input.repository_url))?)
    }
}

impl<R, P, W, V, I, M> DiscoveredRepositories for ImportPublicRepository<R, P, W, V, I, M>
where
    R: RepositoryMutations + OwnerAccount,
    P: GitHosting,
    W: RepositoryFiles,
    V: RepositoryCredentialVault,
    I: IconImages,
    M: CommittedManifestReader,
{
    async fn import(&self, repository: PublicRepository) -> Result<(), ApplicationError> {
        if self.creation.store.url_is_used(&repository.url).await? {
            return Ok(());
        }
        let creator = self
            .creation
            .store
            .owner_uuid()
            .await?
            .ok_or_else(|| Fault::invalid(ErrorCode::UserNotFound, "User does not exist"))?;
        let input = RegisterRepositoryInput {
            platform: repository.platform,
            repository_url: repository.url,
            is_public_repository: true,
            credentials: None,
        };
        let registered = match self.creation.execute(creator, input).await {
            Ok(repo) => repo,
            Err(ApplicationError::Fault(fault)) if fault.code == ErrorCode::RepoUrlExists => {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        self.refresh.execute(registered.uuid, None).await?;
        Ok(())
    }
}

impl<R: RepositoryMutations, P: GitHosting, V: RepositoryCredentialVault>
    SaveRepositoryCredentials<R, P, V>
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        credentials: GitCredentials,
    ) -> Result<(), ApplicationError> {
        let user = Authorization(agent).user(UserRole::User)?;
        let mut repo = CatalogRow::found(self.store.find(uuid).await?)?.repository;
        if repo.is_public_repository {
            return Err(
                Fault::repo_invalid(ErrorCode::RepoPublic, "This Repository is Public").into(),
            );
        }
        let status = if self
            .platforms
            .validate_credentials(repo.platform, &repo.repository_url, &credentials)
            .await
        {
            CredentialStatus::Valid
        } else {
            CredentialStatus::Error
        };
        loop {
            let previous = repo.cipher_credentials_private_repository.as_deref();
            let mut entries = self.vault.open(previous)?;
            entries.set(
                user.uuid,
                RepositoryCredential {
                    credentials: credentials.clone(),
                    status,
                },
            );
            let updated = self.vault.seal(&entries)?;
            if self.store.put_credentials(uuid, previous, &updated).await? {
                return Ok(());
            }
            repo = CatalogRow::found(self.store.find(uuid).await?)?.repository;
        }
    }
}

impl<R: RepositoryCatalog, V: RepositoryCredentialVault, D: RepositoryScheduler>
    ScheduleRepositorySync<R, V, D>
{
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<Uuid, ApplicationError> {
        let authorization = Authorization(agent);
        authorization.require(&[AgentType::Bot, AgentType::User])?;
        let repo = CatalogRow::found(self.store.find(uuid).await?)?.repository;
        authorization.view_repository(&repo)?;
        let Agent::User(user) = agent else {
            return Err(Fault::forbidden(
                ErrorCode::AccessRepoUsersOnly,
                "Repo operation allowed only for Users",
            )
            .into());
        };
        if !repo.is_public_repository {
            let entries = self
                .vault
                .open(repo.cipher_credentials_private_repository.as_deref())?;
            if entries.is_empty() {
                return Err(Fault::forbidden(
                    ErrorCode::AccessRepoNoCredentials,
                    "This Repo has no Credentials",
                )
                .into());
            }
            let credential = entries.get(user.uuid).ok_or_else(|| {
                Fault::forbidden(
                    ErrorCode::AccessNoPlatformCredentials,
                    "This User has no external Platform Credentials for operation with Repo",
                )
            })?;
            if credential.status != CredentialStatus::Valid {
                return Err(credentials_denied(credential.status).into());
            }
        }
        Ok(self
            .dispatcher
            .schedule(
                user.uuid,
                RepositoryJob::One {
                    uuid,
                    requester: Some(user.uuid),
                },
            )
            .await?)
    }
}

impl<D: RepositoryScheduler> ScheduleRepositoryFleetSync<D> {
    pub async fn execute(&self, agent: &Agent) -> Result<Uuid, ApplicationError> {
        let user = Authorization(agent).user(UserRole::Admin)?;
        Ok(self.0.schedule(user.uuid, RepositoryJob::Fleet).await?)
    }
}

impl<
    R: RepositoryMutations,
    P: GitHosting,
    W: RepositoryFiles,
    V: RepositoryCredentialVault,
    M: CommittedManifestReader,
> RefreshRepository<R, P, W, V, M>
{
    pub async fn run_job(&self, job: RepositoryJob) -> Result<String, ApplicationError> {
        match job {
            RepositoryJob::One { uuid, requester } => {
                if self.execute(uuid, requester).await? == RepoStatus::Error {
                    let repo = CatalogRow::found(self.store.find(uuid).await?)?.repository;
                    let error = repo.sync_error.unwrap_or_else(|| "Repo sync failed".into());
                    return Err(Fault::repo_invalid(ErrorCode::RepoSyncFailed, error).into());
                }
                Ok("Repo updated".into())
            }
            RepositoryJob::Fleet => self.sync_fleet().await,
        }
    }

    pub async fn missing_worktrees(&self) -> Result<Vec<Uuid>> {
        let mut missing = Vec::new();
        for uuid in self.store.repository_ids().await? {
            if !self.worktree.has_cache(uuid).await? {
                missing.push(uuid);
            }
        }
        Ok(missing)
    }

    pub async fn restore_missing_worktree(&self, uuid: Uuid) -> Result<bool, ApplicationError> {
        if self.worktree.has_cache(uuid).await? {
            return Ok(false);
        }
        self.run_job(RepositoryJob::One {
            uuid,
            requester: None,
        })
        .await?;
        Ok(true)
    }

    pub async fn sync_fleet(&self) -> Result<String, ApplicationError> {
        let uuids = self.store.repository_ids().await?;
        let mut synced = 0;
        let mut failed = 0;
        let mut skipped = 0;
        for &uuid in &uuids {
            match self.execute(uuid, None).await {
                Ok(RepoStatus::Error) => failed += 1,
                Ok(_) => synced += 1,
                Err(ApplicationError::Fault(fault)) if fault.code == ErrorCode::RepoNotFound => {
                    skipped += 1
                }
                Err(error) => {
                    tracing::warn!(error_code = error.error_code(), %uuid, %error, "Repository sync failed");
                    failed += 1;
                }
            }
        }
        Ok(format!(
            "Synced {synced} of {} repos, failed {failed}, skipped {skipped}",
            uuids.len()
        ))
    }

    pub async fn execute(
        &self,
        uuid: Uuid,
        requester: Option<Uuid>,
    ) -> Result<RepoStatus, ApplicationError> {
        let repository = CatalogRow::found(self.store.find(uuid).await?)?.repository;
        let limits = self.store.repository_sync_limits().await?;
        let now = Utc::now().naive_utc();
        let cutoff = now - TimeDelta::seconds(limits.minimum_seconds);
        match self.store.claim_repository_sync(uuid, now, cutoff).await? {
            SyncClaim::Started => {}
            SyncClaim::Busy(since) => {
                let elapsed = (now - since).as_seconds_f64();
                return Err(Fault::repo_invalid(ErrorCode::RepoSyncTooSoon,
                    format!("Sync is not available, last sync was {elapsed} s ago, but it should have taken at least {} s", limits.minimum_seconds)).into());
            }
            SyncClaim::Missing => {
                return Err(Fault::invalid(ErrorCode::RepoNotFound, "Repo does not exist").into());
            }
        }
        let mut update = RepositorySyncUpdate::from(&repository);
        let outcome = self
            .refresh(&repository, requester, &limits, &mut update)
            .await;
        let error = match &outcome {
            Ok(()) => None,
            Err(ApplicationError::Fault(fault)) => Some(sync_error(fault)),
            Err(ApplicationError::Internal(_)) => {
                update = RepositorySyncUpdate::from(&repository);
                Some(sync_error(&Fault::repo_invalid(
                    ErrorCode::RepoSyncFailed,
                    "Repo sync failed",
                )))
            }
        };
        let status = if error.is_some() {
            RepoStatus::Error
        } else {
            RepoStatus::Updated
        };
        self.store
            .finish_repository_sync(uuid, now, update, error)
            .await?;
        if let Err(error @ ApplicationError::Internal(_)) = outcome {
            return Err(error);
        }
        Ok(status)
    }

    async fn refresh(
        &self,
        repo: &Repository,
        requester: Option<Uuid>,
        limits: &RepositorySyncLimits,
        update: &mut RepositorySyncUpdate,
    ) -> Result<(), ApplicationError> {
        let entries = self
            .vault
            .open(repo.cipher_credentials_private_repository.as_deref())?;
        let credentials = sync_credentials(repo, requester, &entries)?;
        let remote_size = self.platforms.remote_size(repo, credentials).await?;
        limits.check(remote_size)?;
        self.worktree.synchronize(repo, credentials).await?;
        let releases = self.platforms.releases(repo, credentials).await?;
        update.releases = if releases.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&releases).context("Encode repository releases")?)
        };
        let size = self.worktree.cached_size(repo).await?;
        if let Err(error) = limits.check(size) {
            self.worktree.discard_cache(repo.uuid).await?;
            return Err(error.into());
        }
        update.local_size = i32::try_from(size).context("Store local repository size")?;
        update.has_manifest = false;
        update.search = None;
        let Some(commit) = self.worktree.front_commit(repo).await? else {
            return Ok(());
        };
        static MANIFEST: &str = "unit.yml";
        let bytes = match self.worktree.read_at(repo, &commit, MANIFEST).await {
            Ok(bytes) => bytes,
            Err(ApplicationError::Fault(fault)) if fault.code == ErrorCode::GitRepoFileNotFound => {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        update.has_manifest = true;
        update.search = self.manifests.parse(bytes).await?.search().cloned();
        Ok(())
    }
}

impl From<&Repository> for RepositorySyncUpdate {
    fn from(repository: &Repository) -> Self {
        Self {
            releases: repository.releases_data.clone(),
            local_size: repository.local_repository_size,
            has_manifest: repository.is_have_front_unit_yml,
            search: repository.front_unit_yml_search.clone(),
        }
    }
}

impl RepositorySyncLimits {
    fn check(&self, bytes: i64) -> Result<(), Fault> {
        const MEBIBYTE: i64 = 1024 * 1024;
        if (0..=i64::from(self.maximum_mebibytes) * MEBIBYTE).contains(&bytes) {
            return Ok(());
        }
        let megabytes = (bytes as f64 / MEBIBYTE as f64 * 100.0).round_ties_even() / 100.0;
        Err(Fault::git_invalid(
            ErrorCode::GitRepoTooLarge,
            format!(
                "No valid external repo size {megabytes:?} MB, max {} MB",
                self.maximum_mebibytes
            ),
        ))
    }
}

fn sync_credentials<'a>(
    repo: &Repository,
    user: Option<Uuid>,
    entries: &'a RepositoryCredentials,
) -> Result<Option<&'a GitCredentials>, Fault> {
    if repo.is_public_repository {
        return Ok(None);
    }
    if entries.is_empty() {
        return Err(Fault::repo_invalid(
            ErrorCode::RepoCredentialsMissing,
            "Credentials not Exist",
        ));
    }
    let valid = entries.first_valid().ok_or_else(|| {
        Fault::repo_invalid(
            ErrorCode::RepoNoValidCredentials,
            "No valid credentials in credential list",
        )
    })?;
    let Some(user) = user else {
        return Ok(Some(valid));
    };
    let credential = entries.get(user).ok_or_else(|| {
        Fault::repo_invalid(
            ErrorCode::RepoUserNoCredentials,
            "This User has no Credentials",
        )
    })?;
    match credential.status {
        CredentialStatus::Valid => Ok(Some(&credential.credentials)),
        CredentialStatus::Error => Err(Fault::repo_invalid(
            ErrorCode::RepoCredentialsError,
            "Credentials has no permission, status: Error",
        )),
        CredentialStatus::NotVerified => Err(Fault::repo_invalid(
            ErrorCode::RepoCredentialsNotVerified,
            "Credentials has no permission, status: NotVerified",
        )),
    }
}

fn credentials_denied(status: CredentialStatus) -> Fault {
    let status = match status {
        CredentialStatus::Valid => "Valid",
        CredentialStatus::Error => "Error",
        CredentialStatus::NotVerified => "NotVerified",
    };
    Fault::forbidden(
        ErrorCode::AccessPlatformCredentialsStatus,
        format!("Status Credentials external Platform: {status}"),
    )
}

fn url_exists(url: &str) -> Fault {
    Fault::repo_invalid(ErrorCode::RepoUrlExists, format!("Url \"{url}\" is exist"))
}

fn sync_error(fault: &Fault) -> String {
    let label = match fault.kind {
        FaultKind::GitInvalid => "Git Repo Validation Error",
        FaultKind::GitPlatformInvalid => "Git Platform Client Error",
        FaultKind::RepoInvalid => "Repo Validation Error",
        FaultKind::JsonInvalid => "JSON Decode Error",
        _ => "Validation Error",
    };
    format!("PUER{}: {label}: {fault}", fault.code.number())
}
