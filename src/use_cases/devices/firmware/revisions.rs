use std::{future::Future, sync::Arc};

use anyhow::{Context, Result};
use chrono::Utc;
use serde::Serialize;
use uuid::Uuid;

use super::commands::{FirmwareCommandStore, SendUnitCommand};
use crate::entities::devices::{
    firmware::{FirmwareRevision, FirmwareVersion},
    manifest::Manifest,
    manifest_diff::SchemaWarning,
    unit::{Unit, UnitRevision},
};
use crate::entities::identity::{Agent, AgentType, UserRole};
use crate::entities::repositories::Repository;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::environment::{
    EnvironmentStore, FirmwareCredentials, UnitEnvironments,
};
use crate::use_cases::devices::messages::SendDeviceMessage;
use crate::use_cases::devices::unit::{UnitStateCipher, owned_unit};
use crate::use_cases::devices::unit_logs::UnitLogHistory;
use crate::use_cases::devices::unit_management::{
    NewTopic, ProcessorNotifier, new_topics, release_asset, require_release, validate_name,
    validate_pin,
};
use crate::use_cases::errors::{ApplicationError, Fault, FaultKind};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::repositories::mutation::{CommittedManifestReader, RepositoryFiles};
use crate::use_cases::repositories::{RepositoryWorktrees, repository_not_found};

pub enum RevisionResult {
    Saved,
    ConcurrentChange,
    NameConflict,
}

pub trait FirmwareRevisionStore: FirmwareCommandStore + EnvironmentStore {
    fn save_firmware_revision(
        &self,
        previous: &Unit,
        updated: &Unit,
        topics: Vec<NewTopic>,
    ) -> impl Future<Output = Result<RevisionResult>> + Send;
    fn automatic_units(&self) -> impl Future<Output = Result<Vec<Uuid>>> + Send;
}

pub trait FirmwareScheduler: Send + Sync {
    fn schedule_firmware_fleet(&self, creator: Uuid) -> impl Future<Output = Result<Uuid>> + Send;
}

pub struct FirmwareRevisions<R, W, M, C, K, H, P, N> {
    pub environments: Arc<UnitEnvironments<R, W, M, C, K>>,
    pub commands: Arc<SendUnitCommand<R, W, M, H, P>>,
    pub notifier: N,
}

type SharedFirmwareRevisions<R, W, M, C, K, H, P, N> =
    Arc<FirmwareRevisions<R, W, M, C, K, H, P, N>>;

pub struct ChangeFirmware<R, W, M, C, K, H, P, N>(
    pub SharedFirmwareRevisions<R, W, M, C, K, H, P, N>,
);
pub struct UpdateUnitFleet<R, W, M, C, K, H, P, N>(
    pub SharedFirmwareRevisions<R, W, M, C, K, H, P, N>,
);
pub struct PreviewFirmwareChange<R, W, M, C, K, H, P, N>(
    pub SharedFirmwareRevisions<R, W, M, C, K, H, P, N>,
);
pub struct ScheduleFirmwareFleet<D>(pub D);

#[derive(Serialize)]
pub struct FirmwarePreview {
    pub selected_commit: String,
    pub target_commit: String,
    pub warnings: Vec<SchemaWarning>,
}

impl<R, W, M, C, K, H, P, N> FirmwareRevisions<R, W, M, C, K, H, P, N>
where
    R: FirmwareRevisionStore,
    W: RepositoryWorktrees + RepositoryFiles,
    M: CommittedManifestReader,
    C: UnitStateCipher,
    K: FirmwareCredentials,
    H: UnitLogHistory,
    P: SendDeviceMessage,
    N: ProcessorNotifier,
{
    async fn resolve(
        &self,
        repository: &Repository,
        target: &mut Unit,
    ) -> Result<(FirmwareVersion, Manifest), ApplicationError> {
        let revision = FirmwareRevision::new(
            &target.target_branch,
            target.target_commit.as_deref(),
            target.is_auto_update_unit,
            target.is_only_tag_update,
            false,
        );
        validate_pin(&revision)?;
        let (version, manifest) = self
            .environments
            .selected
            .execute(repository, &revision)
            .await?;
        target.is_compilable_unit = manifest
            .search()
            .context("Missing Unit search fields")?
            .is_compiled();
        if target.is_compilable_unit && target.is_auto_update_unit && !target.is_only_tag_update {
            return Err(Fault::unit_invalid(
                ErrorCode::UnitAutoupdateTagsOnly,
                "Compiled units use only tags when updating automatically",
            )
            .into());
        }
        if target.is_auto_update_unit {
            target.target_commit = None;
        }
        require_release(target.is_compilable_unit, &version)?;
        if target.is_compilable_unit {
            release_asset(
                &self.environments.store,
                repository,
                &version,
                target.target_firmware_platform.as_deref(),
            )?;
        }
        Ok((version, manifest))
    }

    async fn save(
        &self,
        previous: &Unit,
        mut updated: Unit,
    ) -> Result<Option<(Unit, FirmwareVersion, Manifest)>, ApplicationError> {
        let store = &self.environments.store;
        let repository = store
            .find(updated.repo_uuid)
            .await?
            .ok_or_else(repository_not_found)?
            .repository;
        let (version, manifest) = self.resolve(&repository, &mut updated).await?;
        if updated
            .cipher_env_dict
            .as_ref()
            .is_some_and(|value| !value.is_empty())
        {
            let environment = self
                .environments
                .assemble(&updated, &manifest, &version.commit, Default::default())
                .await?;
            updated.cipher_env_dict = Some(self.environments.encode(environment, &manifest)?);
        }
        let topics = new_topics(&manifest, store.default_last_value_enabled().await?);
        updated.last_update_datetime = Utc::now().naive_utc();
        match store
            .save_firmware_revision(previous, &updated, topics)
            .await?
        {
            RevisionResult::Saved => Ok(Some((updated, version, manifest))),
            RevisionResult::ConcurrentChange => Ok(None),
            RevisionResult::NameConflict => {
                Err(Fault::unit_invalid(ErrorCode::UnitNameNotUnique, "Name is not unique").into())
            }
        }
    }
}

impl<R, W, M, C, K, H, P, N> ChangeFirmware<R, W, M, C, K, H, P, N>
where
    R: FirmwareRevisionStore,
    W: RepositoryWorktrees + RepositoryFiles,
    M: CommittedManifestReader,
    C: UnitStateCipher,
    K: FirmwareCredentials,
    H: UnitLogHistory,
    P: SendDeviceMessage,
    N: ProcessorNotifier,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        data: UnitRevision,
    ) -> Result<Unit, ApplicationError> {
        let store = &self.0.environments.store;
        loop {
            let previous = owned_unit(store, agent, uuid, &[AgentType::User]).await?;
            validate_name(data.name.as_deref().unwrap_or(&previous.name))?;
            let mut updated = previous.clone();
            updated.revise(data.clone());
            let Some((updated, version, manifest)) = self.0.save(&previous, updated).await? else {
                continue;
            };
            self.0.notifier.reload().await;
            match self.0.commands.update(uuid, &version, &manifest).await {
                Ok(()) => {}
                Err(ApplicationError::Fault(Fault {
                    kind: FaultKind::MqttInvalid,
                    ..
                })) => {}
                Err(error) => return Err(error),
            }
            return Ok(store.unit(uuid).await?.unwrap_or(updated));
        }
    }
}

impl<R, W, M, C, K, H, P, N> PreviewFirmwareChange<R, W, M, C, K, H, P, N>
where
    R: FirmwareRevisionStore,
    W: RepositoryWorktrees + RepositoryFiles,
    M: CommittedManifestReader,
    C: UnitStateCipher,
    K: FirmwareCredentials,
    H: UnitLogHistory,
    P: SendDeviceMessage,
    N: ProcessorNotifier,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        data: UnitRevision,
    ) -> Result<FirmwarePreview, ApplicationError> {
        let store = &self.0.environments.store;
        let before = owned_unit(store, agent, uuid, &[AgentType::User]).await?;
        let mut target = before.clone();
        target.revise(data);
        validate_pin(&target.revision())?;
        if target.is_auto_update_unit {
            return Err(Fault::unit_invalid(
                ErrorCode::UnitUpdatePreviewManualOnly,
                "Update preview is available for manual updates only",
            )
            .into());
        }
        let repository = store
            .find(before.repo_uuid)
            .await?
            .ok_or_else(repository_not_found)?
            .repository;
        let selected = &self.0.environments.selected;
        let from = selected
            .select_version(&repository, &before.revision())
            .await?;
        let (to, target_manifest) = self.0.resolve(&repository, &mut target).await?;
        let warnings = if from.commit == to.commit {
            Vec::new()
        } else {
            let before_manifest = selected.read_commit(&repository, &from.commit).await?;
            SchemaWarning::compare(&before_manifest, &target_manifest)
        };
        Ok(FirmwarePreview {
            selected_commit: from.commit,
            target_commit: to.commit,
            warnings,
        })
    }
}

impl<R, W, M, C, K, H, P, N> UpdateUnitFleet<R, W, M, C, K, H, P, N>
where
    R: FirmwareRevisionStore,
    W: RepositoryWorktrees + RepositoryFiles,
    M: CommittedManifestReader,
    C: UnitStateCipher,
    K: FirmwareCredentials,
    H: UnitLogHistory,
    P: SendDeviceMessage,
    N: ProcessorNotifier,
{
    pub async fn execute(&self) -> Result<String, ApplicationError> {
        let units = self.0.environments.store.automatic_units().await?;
        let (mut updated, mut failed) = (0, 0);
        for uuid in units {
            match self.update_unit(uuid).await {
                Ok(true) => updated += 1,
                Ok(false) => {}
                Err(error) => {
                    failed += 1;
                    tracing::warn!(error_code = error.error_code(), %uuid, %error, "Cannot update Unit firmware");
                }
            }
        }
        Ok(format!("Updated {updated}, failed {failed}"))
    }

    async fn update_unit(&self, uuid: Uuid) -> Result<bool, ApplicationError> {
        loop {
            let unit = self.0.environments.store.unit(uuid).await?;
            let Some(unit) = unit.filter(|unit| unit.is_auto_update_unit) else {
                return Ok(false);
            };
            let Some((_, version, manifest)) = self.0.save(&unit, unit.clone()).await? else {
                continue;
            };
            self.0.notifier.reload().await;
            self.0.commands.update(uuid, &version, &manifest).await?;
            return Ok(true);
        }
    }
}

impl<D: FirmwareScheduler> ScheduleFirmwareFleet<D> {
    pub async fn execute(&self, agent: &Agent) -> Result<Uuid, ApplicationError> {
        let creator = Authorization(agent).user(UserRole::Admin)?.uuid;
        Ok(self.0.schedule_firmware_fleet(creator).await?)
    }
}
