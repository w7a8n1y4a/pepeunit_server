use std::collections::{BTreeMap, HashMap};
use std::future::Future;

use anyhow::{Context, Result};
use chrono::{NaiveDateTime, Utc};
use uuid::Uuid;

use super::manifest::ManifestFile;
use super::unit::{UnitCatalog, UnitOwners, owned_unit, unit_not_found};
use crate::entities::devices::{
    firmware::{FirmwareRevision, FirmwareVersion},
    manifest::Manifest,
    payload::Declaration,
    topics::{Direction, UnitIo, Visibility},
    unit::Unit,
};
use crate::entities::identity::icons::IconContent;
use crate::entities::identity::{Agent, AgentType, UserRole};
use crate::entities::repositories::{CredentialStatus, FirmwarePlatform, Repository};
use crate::entities::shared::{error_code::ErrorCode, name::NamePolicy};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::{authorization::Authorization, icons::IconImages};
use crate::use_cases::repositories::mutation::{CommittedManifestReader, RepositoryFiles};
use crate::use_cases::repositories::{
    CatalogRow, RepositoryCatalog, RepositoryCredentialVault, RepositoryWorktrees,
    repository_not_found,
};

pub struct NewUnitCommand {
    pub repo_uuid: Uuid,
    pub visibility_level: Visibility,
    pub name: String,
    pub target_branch: String,
    pub is_auto_update_unit: bool,
    pub is_only_tag_update: bool,
    pub target_firmware_platform: Option<String>,
    pub target_commit: Option<String>,
}

pub struct CreateUnitRecord {
    pub uuid: Uuid,
    pub creator: Uuid,
    pub data: NewUnitCommand,
    pub compiled: bool,
    pub created: NaiveDateTime,
    pub topics: Vec<NewTopic>,
}

pub struct NewTopic {
    pub name: String,
    pub direction: Direction,
    pub default_last_value: bool,
}

pub struct UnitTopic {
    pub topic: String,
    pub qos: u8,
}

pub struct UnitTopics {
    pub input: BTreeMap<String, UnitTopic>,
    pub output: BTreeMap<String, UnitTopic>,
}

pub trait UnitManagementStore: UnitCatalog + UnitOwners + RepositoryCatalog {
    fn default_last_value_enabled(&self) -> impl Future<Output = Result<bool>> + Send;
    fn create_unit(
        &self,
        record: CreateUnitRecord,
        icon: IconContent,
    ) -> impl Future<Output = Result<Option<Unit>>> + Send;
    fn delete_unit(&self, uuid: Uuid) -> impl Future<Output = Result<Option<Vec<Uuid>>>> + Send;
    fn topic_uuids(
        &self,
        unit: Uuid,
    ) -> impl Future<Output = Result<HashMap<(Direction, String), Uuid>>> + Send;
}

pub trait ProcessorNotifier: Send + Sync {
    fn reload(&self) -> impl Future<Output = ()> + Send;
}

pub trait UnitHistory: Send + Sync {
    fn clear(&self, units: &[Uuid], topics: &[Uuid]) -> impl Future<Output = Result<()>> + Send;
}

pub struct ReadSelectedManifest<W, M> {
    pub worktrees: W,
    pub documents: M,
}

pub struct CreateUnit<R, W, M, I, V, P> {
    pub store: R,
    pub selected: ReadSelectedManifest<W, M>,
    pub images: I,
    pub vault: V,
    pub notifier: P,
}

pub struct RemoveUnit<R, H, P> {
    pub store: R,
    pub history: H,
    pub notifier: P,
}

pub struct ListUnitTopics<R, W, M> {
    pub store: R,
    pub selected: ReadSelectedManifest<W, M>,
    pub domain: String,
}

impl<W: RepositoryWorktrees + RepositoryFiles, M: CommittedManifestReader>
    ReadSelectedManifest<W, M>
{
    pub(crate) async fn for_uuid(
        &self,
        store: &(impl UnitCatalog + RepositoryCatalog),
        uuid: Uuid,
    ) -> Result<(FirmwareVersion, Manifest), ApplicationError> {
        let unit = store.unit(uuid).await?.ok_or_else(unit_not_found)?;
        self.for_unit(store, &unit).await
    }

    pub(super) async fn for_unit(
        &self,
        catalog: &impl RepositoryCatalog,
        unit: &Unit,
    ) -> Result<(FirmwareVersion, Manifest), ApplicationError> {
        let row = catalog
            .find(unit.repo_uuid)
            .await?
            .ok_or_else(repository_not_found)?;
        self.execute(&row.repository, &unit.revision()).await
    }

    pub async fn execute(
        &self,
        repo: &Repository,
        revision: &FirmwareRevision<'_>,
    ) -> Result<(FirmwareVersion, Manifest), ApplicationError> {
        let version = self.select_version(repo, revision).await?;
        let manifest = self.read_commit(repo, &version.commit).await?;
        Ok((version, manifest))
    }

    pub(super) async fn select_version(
        &self,
        repo: &Repository,
        revision: &FirmwareRevision<'_>,
    ) -> Result<FirmwareVersion, ApplicationError> {
        let version = self.worktrees.select_firmware(repo, revision).await?;
        require_release(revision.release_required, &version)?;
        Ok(version)
    }

    pub(super) async fn read_commit(
        &self,
        repo: &Repository,
        commit: &str,
    ) -> Result<Manifest, ApplicationError> {
        let content = self
            .worktrees
            .read_at(repo, commit, ManifestFile::NAME)
            .await?;
        ManifestFile::validate_size(content.len())?;
        self.documents.parse(content).await
    }
}

pub(crate) fn manifest_field<'a>(
    io: &UnitIo,
    version: &FirmwareVersion,
    manifest: &'a Manifest,
) -> Result<&'a Declaration, Fault> {
    manifest
        .topics(io.direction)
        .get(&io.topic_name)
        .map(AsRef::as_ref)
        .ok_or_else(|| {
            Fault::unit_io_invalid(
                ErrorCode::UnitIoNotFound,
                format!(
                    "UnitIO {} '{}' is missing for commit {}",
                    io.direction.as_wire(),
                    io.topic_name,
                    version.commit
                ),
            )
        })
}

impl<R, W, M, I, V, P> CreateUnit<R, W, M, I, V, P>
where
    R: UnitManagementStore,
    W: RepositoryWorktrees + RepositoryFiles,
    M: CommittedManifestReader,
    I: IconImages,
    V: RepositoryCredentialVault,
    P: ProcessorNotifier,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        mut data: NewUnitCommand,
    ) -> Result<Unit, ApplicationError> {
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        validate_name(&data.name)?;
        let row = self
            .store
            .find(data.repo_uuid)
            .await?
            .ok_or_else(repository_not_found)?;
        check_repo_credentials(&self.vault, &row.repository, creator)?;
        let created = Utc::now().naive_utc();
        let revision = data.revision();
        validate_pin(&revision)?;
        let (version, manifest) = self.selected.execute(&row.repository, &revision).await?;
        let compiled = manifest
            .search()
            .context("Missing Unit search fields")?
            .is_compiled();
        validate_update_mode(compiled, data.is_auto_update_unit, data.is_only_tag_update)?;
        require_release(compiled, &version)?;
        if compiled {
            release_asset(
                &self.store,
                &row,
                &version,
                data.target_firmware_platform.as_deref(),
            )?;
        }
        if data.is_auto_update_unit {
            data.target_commit = None;
        }
        let uuid = Uuid::new_v4();
        let icon = self.images.generate(uuid.to_string()).await?;
        let defaults = self.store.default_last_value_enabled().await?;
        let topics = new_topics(&manifest, defaults);
        let unit = self
            .store
            .create_unit(
                CreateUnitRecord {
                    uuid,
                    creator,
                    data,
                    compiled,
                    created,
                    topics,
                },
                icon,
            )
            .await?
            .ok_or_else(|| {
                Fault::unit_invalid(ErrorCode::UnitNameNotUnique, "Name is not unique")
            })?;
        self.notifier.reload().await;
        Ok(unit)
    }
}

impl<R: UnitManagementStore, H: UnitHistory, P: ProcessorNotifier> RemoveUnit<R, H, P> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<(), ApplicationError> {
        let authorization = Authorization(agent);
        authorization.user(UserRole::User)?;
        let creator = self
            .store
            .unit_owner(uuid)
            .await?
            .ok_or_else(unit_not_found)?;
        authorization.check_creator(Some(creator), "Unit")?;
        let topics = self
            .store
            .delete_unit(uuid)
            .await?
            .ok_or_else(unit_not_found)?;
        self.notifier.reload().await;
        self.history.clear(&[uuid], &topics).await?;
        Ok(())
    }
}

impl<R: UnitManagementStore, W: RepositoryWorktrees + RepositoryFiles, M: CommittedManifestReader>
    ListUnitTopics<R, W, M>
{
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<UnitTopics, ApplicationError> {
        let unit = owned_unit(
            &self.store,
            agent,
            uuid,
            &[AgentType::User, AgentType::Unit],
        )
        .await?;
        let (version, manifest) = self.selected.for_unit(&self.store, &unit).await?;
        let addresses = self.store.topic_uuids(uuid).await?;
        let [input, output] = Direction::ALL.map(|direction| {
            manifest
                .topics(direction)
                .iter()
                .map(|(name, declaration)| {
                    let uuid = addresses.get(&(direction, name.clone())).ok_or_else(|| {
                        Fault::unit_io_invalid(
                            ErrorCode::UnitIoNotFound,
                            format!(
                                "UnitIO {} '{name}' is missing for commit {}",
                                direction.as_wire(),
                                version.commit
                            ),
                        )
                    })?;
                    Ok((
                        name.clone(),
                        UnitTopic {
                            topic: format!("{}/{uuid}", self.domain),
                            qos: declaration.qos.unwrap_or_default(),
                        },
                    ))
                })
                .collect::<Result<BTreeMap<_, _>, Fault>>()
        });
        Ok(UnitTopics {
            input: input?,
            output: output?,
        })
    }
}

impl NewUnitCommand {
    fn revision(&self) -> FirmwareRevision<'_> {
        FirmwareRevision::new(
            &self.target_branch,
            self.target_commit.as_deref(),
            self.is_auto_update_unit,
            self.is_only_tag_update,
            false,
        )
    }
}

pub(super) fn validate_name(name: &str) -> Result<(), Fault> {
    if NamePolicy::allows(name) {
        return Ok(());
    }
    Err(Fault::unit_invalid(
        ErrorCode::UnitNameInvalid,
        "Name is not correct",
    ))
}

pub(super) fn validate_pin(revision: &FirmwareRevision<'_>) -> Result<(), Fault> {
    if let Some(commit) = revision.pinned
        && (commit.is_empty() || revision.branch.is_empty())
    {
        return Err(Fault::unit_invalid(
            ErrorCode::UnitManualUpdateBranchCommit,
            "Unit updated manually requires branch and commit to be filled out",
        ));
    }
    Ok(())
}

pub(super) fn validate_update_mode(
    compiled: bool,
    auto_update: bool,
    tags_only: bool,
) -> Result<(), Fault> {
    if FirmwareRevision::allows_update_mode(compiled, auto_update, tags_only) {
        return Ok(());
    }
    Err(Fault::unit_invalid(
        ErrorCode::UnitAutoupdateTagsOnly,
        "Compiled units use only tags when updating automatically",
    ))
}

pub(super) fn require_release(compiled: bool, version: &FirmwareVersion) -> Result<(), Fault> {
    if compiled && version.tag.is_none() {
        return Err(Fault::git_invalid(
            ErrorCode::GitRepoCommitWithoutTag,
            format!("Commit {} without Tag", version.commit),
        ));
    }
    Ok(())
}

pub(super) fn release_asset(
    store: &impl RepositoryCatalog,
    row: &CatalogRow,
    version: &FirmwareVersion,
    platform: Option<&str>,
) -> Result<FirmwarePlatform, ApplicationError> {
    let mut releases = store
        .firmware_releases(row)?
        .ok_or_else(|| Fault::invalid(ErrorCode::RepoReleasesMissing, "Releases does not exist"))?;
    let items = version
        .tag
        .as_ref()
        .and_then(|tag| releases.shift_remove(tag))
        .filter(|items| !items.is_empty())
        .ok_or_else(|| {
            Fault::git_invalid(
                ErrorCode::GitRepoTagNoPlatforms,
                "Release tag has no platforms",
            )
        })?;
    if let Some(index) = items
        .iter()
        .position(|item| Some(item.name.as_str()) == platform)
    {
        return Ok(items
            .into_iter()
            .nth(index)
            .expect("Located firmware platform"));
    }
    let names = items
        .iter()
        .map(|item| format!("'{}'", item.name))
        .collect::<Vec<_>>()
        .join(", ");
    Err(Fault::git_invalid(
        ErrorCode::GitRepoPlatformNotFound,
        format!(
            "Platform {} not found, available: [{names}]",
            platform.unwrap_or("None")
        ),
    )
    .into())
}

pub(super) fn check_repo_credentials(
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
    match entry.status {
        CredentialStatus::Valid => Ok(()),
        CredentialStatus::Error => Err(Fault::forbidden(
            ErrorCode::AccessPlatformCredentialsStatus,
            "Status Credentials external Platform: Error",
        )
        .into()),
        CredentialStatus::NotVerified => Err(Fault::forbidden(
            ErrorCode::AccessPlatformCredentialsStatus,
            "Status Credentials external Platform: NotVerified",
        )
        .into()),
    }
}

pub(super) fn new_topics(manifest: &Manifest, defaults: bool) -> Vec<NewTopic> {
    let mut topics = Vec::new();
    for direction in Direction::ALL {
        let mut names: Vec<_> = manifest.topics(direction).keys().collect();
        names.sort_unstable();
        topics.extend(names.into_iter().map(|name| NewTopic {
            name: name.clone(),
            direction,
            default_last_value: defaults && !manifest.is_reserved(direction, name),
        }));
    }
    topics
}
