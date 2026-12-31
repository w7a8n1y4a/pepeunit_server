use std::cmp::Reverse;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, NaiveDateTime, TimeDelta, Utc};
use uuid::Uuid;

use super::{
    CatalogRow, RepositoryCatalog, RepositoryCredentialVault, credentials_denied,
    require_repository_credentials,
};
use crate::entities::devices::manifest::{Manifest, ManifestSearch};
use crate::entities::identity::icons::IconContent;
use crate::entities::identity::{Agent, AgentType, UserRole};
use crate::entities::instances::PublicRepository;
use crate::entities::operations::OperationTargets;
use crate::entities::repositories::{
    CredentialStatus, FirmwareAsset, GitCredentials, GitPlatform, RepoStatus, Repository,
    RepositoryAddress, RepositoryCredential, RepositoryCredentials, RepositoryReleaseSummary,
};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::manifest::ManifestFile;
use crate::use_cases::devices::unit_management::{NewTopic, ProcessorNotifier, new_topics};
use crate::use_cases::errors::{ApplicationError, Fault, FaultKind};
use crate::use_cases::federation::collection::DiscoveredRepositories;
use crate::use_cases::identity::{OwnerAccount, authorization::Authorization, icons::IconImages};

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

pub struct GitHostingSettings {
    pub timeout: Duration,
    pub connect_timeout: Duration,
    pub github: GitCredentials,
}

pub trait GitHostingRuntime: Send + Sync {
    fn git_hosting_settings(&self) -> impl Future<Output = Result<GitHostingSettings>> + Send;
}

pub struct RepositorySnapshot {
    pub branches: Vec<String>,
    pub tag_groups: Vec<RepositoryTagGroup>,
}

impl RepositorySnapshot {
    pub const MAX_BYTES: usize = 64 * 1024 * 1024;
}

pub struct RepositoryTagGroup {
    pub available_branches: Vec<String>,
    pub unit_yml_file: Option<Vec<u8>>,
    pub tags: Vec<SyncedTag>,
}

pub struct SyncedTag {
    pub tag_name: String,
    pub release_publish_datetime: Option<DateTime<Utc>>,
    pub assets: Option<Vec<FirmwareAsset>>,
}

#[derive(Default)]
pub(crate) struct RepositoryFront {
    order: Option<(bool, Option<DateTime<Utc>>, Reverse<String>)>,
    pub search: Option<ManifestSearch>,
    pub latest_release: Option<RepositoryReleaseSummary>,
}

impl RepositoryFront {
    pub fn consider(
        &mut self,
        tag: &SyncedTag,
        branches: &[String],
        manifest: &Manifest,
        now: DateTime<Utc>,
    ) {
        let published = tag.release_publish_datetime.filter(|date| *date <= now);
        let asset_count = tag.assets.as_ref().map_or(0, Vec::len);
        let can_update = published.is_some() && asset_count > 0 && !branches.is_empty();
        let order = (can_update, published, Reverse(tag.tag_name.clone()));
        if self.order.as_ref().is_some_and(|current| *current >= order) {
            return;
        }
        self.order = Some(order);
        self.search = manifest.search().cloned();
        self.latest_release = can_update.then(|| RepositoryReleaseSummary {
            tag_name: tag.tag_name.clone(),
            asset_count,
        });
    }
}

pub struct RepositorySyncUpdate {
    pub snapshot: RepositorySnapshot,
    pub search: Option<ManifestSearch>,
    pub latest_release: Option<RepositoryReleaseSummary>,
    pub topics_by_tag: HashMap<String, Arc<[NewTopic]>>,
}

pub enum SyncClaim {
    Started(Box<Repository>),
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
    fn minimum_sync_interval(&self) -> impl Future<Output = Result<i64>> + Send;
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
        update: Option<RepositorySyncUpdate>,
        error: Option<String>,
    ) -> impl Future<Output = Result<bool>> + Send;
    fn repository_addresses(&self) -> impl Future<Output = Result<Vec<(Uuid, String)>>> + Send;
}

pub trait GitHosting: Send + Sync {
    fn validate_credentials(
        &self,
        platform: GitPlatform,
        url: &str,
        credentials: &GitCredentials,
    ) -> impl Future<Output = bool> + Send;
    fn snapshot(
        &self,
        repo: &Repository,
        credentials: Option<&GitCredentials>,
    ) -> impl Future<Output = Result<RepositorySnapshot, ApplicationError>> + Send;
}

pub trait TaggedManifestReader: Send + Sync {
    fn parse(
        &self,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<Manifest, ApplicationError>> + Send;
}

pub enum RepositoryJob {
    One {
        uuid: Uuid,
        requester: Option<Uuid>,
        repository_url: String,
    },
    Fleet,
}

pub trait RepositoryScheduler: Send + Sync {
    fn schedule(
        &self,
        creator: Uuid,
        job: RepositoryJob,
    ) -> impl Future<Output = Result<Uuid, ApplicationError>> + Send;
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

pub struct ImportPublicRepository<R, P, V, I, M, N> {
    pub creation: CreateGitRepository<R, P, V, I>,
    pub refresh: Arc<RefreshRepository<R, P, V, M, N>>,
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

pub struct RefreshRepository<R, P, V, M, N> {
    pub store: R,
    pub platforms: P,
    pub vault: V,
    pub manifests: M,
    pub notifier: N,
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
                    repository_url: repository.repository_url.clone(),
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
        if !RepositoryAddress::is_valid(&input.repository_url) {
            return Err(Fault::repo_invalid(ErrorCode::RepoUrlInvalid, "Use an HTTP or HTTPS repository URL ending in .git, without credentials, a query, or a fragment").into());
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

impl<R, P, V, I, M, N> DiscoveredRepositories for ImportPublicRepository<R, P, V, I, M, N>
where
    R: RepositoryMutations + OwnerAccount,
    P: GitHosting,
    V: RepositoryCredentialVault,
    I: IconImages,
    M: TaggedManifestReader,
    N: ProcessorNotifier,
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
        require_repository_credentials(&self.vault, &repo, user.uuid)?;
        self.dispatcher
            .schedule(
                user.uuid,
                RepositoryJob::One {
                    uuid,
                    requester: Some(user.uuid),
                    repository_url: repo.repository_url,
                },
            )
            .await
    }
}

impl<D: RepositoryScheduler> ScheduleRepositoryFleetSync<D> {
    pub async fn execute(&self, agent: &Agent) -> Result<Uuid, ApplicationError> {
        let user = Authorization(agent).user(UserRole::Admin)?;
        self.0.schedule(user.uuid, RepositoryJob::Fleet).await
    }
}

impl<R, P, V, M, N> RefreshRepository<R, P, V, M, N>
where
    R: RepositoryMutations,
    P: GitHosting,
    V: RepositoryCredentialVault,
    M: TaggedManifestReader,
    N: ProcessorNotifier,
{
    pub async fn run_job(
        &self,
        job: RepositoryJob,
        targets: &mut OperationTargets,
    ) -> Result<String, ApplicationError> {
        match job {
            RepositoryJob::One {
                uuid,
                requester,
                repository_url,
            } => {
                targets.repository(uuid, repository_url);
                if self.execute(uuid, requester).await? == RepoStatus::Error {
                    let repo = CatalogRow::found(self.store.find(uuid).await?)?.repository;
                    let error = repo.sync_error.unwrap_or_else(|| "Repo sync failed".into());
                    return Err(Fault::repo_invalid(ErrorCode::RepoSyncFailed, error).into());
                }
                Ok("Repo updated".into())
            }
            RepositoryJob::Fleet => self.sync_fleet(targets).await,
        }
    }

    pub async fn sync_fleet(
        &self,
        targets: &mut OperationTargets,
    ) -> Result<String, ApplicationError> {
        let repositories = self.store.repository_addresses().await?;
        let total = repositories.len();
        let minimum_seconds = self.store.minimum_sync_interval().await?;
        let mut synced = 0;
        let mut skipped = 0;
        for (uuid, url) in repositories {
            match self.sync(uuid, None, minimum_seconds).await {
                Ok(RepoStatus::Error) => targets.repository(uuid, url),
                Ok(_) => synced += 1,
                Err(ApplicationError::Fault(fault)) if fault.code == ErrorCode::RepoNotFound => {
                    skipped += 1
                }
                Err(error) => {
                    tracing::warn!(error_code = error.error_code(), %uuid, %error, "Repository sync failed");
                    targets.repository(uuid, url);
                }
            }
        }
        Ok(format!(
            "Synced {synced} of {total} repos, failed {}, skipped {skipped}",
            targets.count
        ))
    }

    pub async fn execute(
        &self,
        uuid: Uuid,
        requester: Option<Uuid>,
    ) -> Result<RepoStatus, ApplicationError> {
        let minimum_seconds = self.store.minimum_sync_interval().await?;
        self.sync(uuid, requester, minimum_seconds).await
    }

    async fn sync(
        &self,
        uuid: Uuid,
        requester: Option<Uuid>,
        minimum_seconds: i64,
    ) -> Result<RepoStatus, ApplicationError> {
        let now = Utc::now().naive_utc();
        let cutoff = now - TimeDelta::seconds(minimum_seconds);
        let repository = match self.store.claim_repository_sync(uuid, now, cutoff).await? {
            SyncClaim::Started(repository) => repository,
            SyncClaim::Busy(since) => {
                let elapsed = (now - since).as_seconds_f64();
                return Err(Fault::repo_invalid(ErrorCode::RepoSyncTooSoon,
                    format!("Sync is not available, last sync was {elapsed} s ago, but it should have taken at least {} s", minimum_seconds)).into());
            }
            SyncClaim::Missing => {
                return Err(Fault::invalid(ErrorCode::RepoNotFound, "Repo does not exist").into());
            }
        };
        let outcome = self.refresh(&repository, requester).await;
        let (update, error) = match &outcome {
            Ok(_) => (true, None),
            Err(ApplicationError::Fault(fault)) => (false, Some(sync_error(fault))),
            Err(ApplicationError::Internal(_)) => (
                false,
                Some(sync_error(&Fault::repo_invalid(
                    ErrorCode::RepoSyncFailed,
                    "Repo sync failed",
                ))),
            ),
        };
        let status = if update {
            RepoStatus::Updated
        } else {
            RepoStatus::Error
        };
        match outcome {
            Ok(update) => {
                if self
                    .store
                    .finish_repository_sync(uuid, now, Some(update), None)
                    .await?
                {
                    self.notifier.reload().await;
                }
            }
            Err(failure) => {
                self.store
                    .finish_repository_sync(uuid, now, None, error)
                    .await?;
                if matches!(failure, ApplicationError::Internal(_)) {
                    return Err(failure);
                }
            }
        }
        Ok(status)
    }

    async fn refresh(
        &self,
        repo: &Repository,
        requester: Option<Uuid>,
    ) -> Result<RepositorySyncUpdate, ApplicationError> {
        let entries = self
            .vault
            .open(repo.cipher_credentials_private_repository.as_deref())?;
        let credentials = sync_credentials(repo, requester, &entries)?;
        let mut snapshot = self.platforms.snapshot(repo, credentials).await?;
        let mut front = RepositoryFront::default();
        let mut topics_by_tag = HashMap::new();
        let now = Utc::now();
        for group in &mut snapshot.tag_groups {
            let Some(bytes) = group.unit_yml_file.take() else {
                continue;
            };
            let parsed = match ManifestFile::validate_size(bytes.len()) {
                Ok(()) => self.manifests.parse(bytes.clone()).await,
                Err(fault) => Err(fault.into()),
            };
            match parsed {
                Ok(manifest) => {
                    let topics: Arc<[NewTopic]> = new_topics(&manifest).into();
                    for tag in &group.tags {
                        topics_by_tag.insert(tag.tag_name.clone(), Arc::clone(&topics));
                        front.consider(tag, &group.available_branches, &manifest, now);
                    }
                    group.unit_yml_file = Some(bytes);
                }
                Err(ApplicationError::Fault(error)) => {
                    tracing::warn!(repo_uuid = %repo.uuid, tag_name = %group.tags[0].tag_name, %error, "Invalid tagged Unit manifest");
                }
                Err(error) => return Err(error),
            }
        }
        Ok(RepositorySyncUpdate {
            snapshot,
            search: front.search,
            latest_release: front.latest_release,
            topics_by_tag,
        })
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
