use std::{
    collections::{HashMap, hash_map::Entry},
    future::Future,
    sync::Arc,
};

use anyhow::Result;
use chrono::Utc;
use serde::Serialize;
use uuid::Uuid;

use super::update::{FirmwareRequestOrigin, FirmwareUpdateStore, SendFirmwareUpdate};
use super::{find_asset, no_selected_tag, select_tag, unit_firmware_tag, validate_tag_branch};
use crate::entities::devices::{
    firmware::{BackendCommand, FirmwareTag},
    manifest::Manifest,
    manifest_diff::SchemaWarning,
    topics::Direction,
    unit::{Unit, UnitRevision},
};
use crate::entities::identity::{Agent, AgentType, UserRole};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::environment::{
    EnvironmentStore, FirmwareCredentials, FirmwareIntervals, UnitEnvironments,
};
use crate::use_cases::devices::messages::SendDeviceMessage;
use crate::use_cases::devices::unit::{UnitStateCipher, owned_unit};
use crate::use_cases::devices::unit_management::{
    NewTopic, ProcessorNotifier, new_topics, validate_name,
};
use crate::use_cases::errors::{ApplicationError, Fault, FaultKind};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::repositories::mutation::TaggedManifestReader;
use crate::use_cases::repositories::{CatalogRow, RepositoryTags, repository_not_found};

pub enum RevisionResult {
    Saved(Box<Unit>),
    ConcurrentChange,
    NameConflict,
}

pub struct AutomaticRevisions {
    pub units: Vec<Unit>,
    pub manifests: HashMap<Uuid, Vec<u8>>,
}

pub struct RevisionSettings {
    pub intervals: FirmwareIntervals,
}

pub trait FirmwareRevisionStore: FirmwareUpdateStore + EnvironmentStore {
    fn save_firmware_revision(
        &self,
        previous: &Unit,
        updated: &Unit,
        tag: &FirmwareTag,
        topics: Vec<NewTopic>,
    ) -> impl Future<Output = Result<RevisionResult>> + Send;
    fn automatic_revisions(&self) -> impl Future<Output = Result<AutomaticRevisions>> + Send;
    fn revision_settings(&self) -> impl Future<Output = Result<RevisionSettings>> + Send;
}

pub trait FirmwareScheduler: Send + Sync {
    fn schedule_firmware_fleet(
        &self,
        creator: Uuid,
    ) -> impl Future<Output = Result<Uuid, ApplicationError>> + Send;
}

pub struct FirmwareRevisions<R, W, M, C, K, P, N> {
    pub environments: Arc<UnitEnvironments<R, W, M, C, K>>,
    pub firmware_update: Arc<SendFirmwareUpdate<R, W, M, P>>,
    pub notifier: N,
}

type SharedFirmwareRevisions<R, W, M, C, K, P, N> = Arc<FirmwareRevisions<R, W, M, C, K, P, N>>;

pub struct ChangeFirmware<R, W, M, C, K, P, N>(pub SharedFirmwareRevisions<R, W, M, C, K, P, N>);
pub struct SendLatestFirmwareUpdate<R, W, M, C, K, P, N>(
    pub SharedFirmwareRevisions<R, W, M, C, K, P, N>,
);
pub struct UpdateUnitFleet<R, W, M, C, K, P, N>(pub SharedFirmwareRevisions<R, W, M, C, K, P, N>);
pub struct PreviewFirmwareChange<R, W, M, C, K, P, N>(
    pub SharedFirmwareRevisions<R, W, M, C, K, P, N>,
);
pub struct ScheduleFirmwareFleet<D>(pub D);

#[derive(Serialize)]
pub struct FirmwarePreview {
    pub selected_tag_name: Option<String>,
    pub target_tag_name: String,
    pub warnings: Vec<SchemaWarning>,
}

impl<R, W, M, C, K, P, N> FirmwareRevisions<R, W, M, C, K, P, N>
where
    R: FirmwareRevisionStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    K: FirmwareCredentials,
    P: SendDeviceMessage,
    N: ProcessorNotifier,
{
    async fn resolve(
        &self,
        row: &CatalogRow,
        target: &Unit,
        validate_branch: bool,
    ) -> Result<(FirmwareTag, Manifest), ApplicationError> {
        let selected = &self.environments.selected;
        let tag = select_tag(&selected.tags, &row.repository, &target.selection()).await?;
        if !target.is_auto_update_unit && validate_branch {
            validate_tag_branch(&row.repository, &target.target_branch, &tag)?;
        }
        if let Some(name) = &target.target_firmware_asset {
            find_asset(&tag, name)?;
        }
        let manifest = selected.read(&tag).await?;
        Ok((FirmwareTag::from(&tag), manifest))
    }

    async fn save(
        &self,
        previous: &Unit,
        updated: Unit,
        select_tag: bool,
    ) -> Result<Option<(Unit, FirmwareTag, Manifest)>, ApplicationError> {
        let store = &self.environments.store;
        let row = store
            .find(updated.repo_uuid)
            .await?
            .ok_or_else(repository_not_found)?;
        let validate_branch = select_tag || previous.target_branch != updated.target_branch;
        let (version, manifest) = self.resolve(&row, &updated, validate_branch).await?;
        let settings = store.revision_settings().await?;
        Ok(self
            .save_resolved(previous, updated, &version, &manifest, &settings)
            .await?
            .map(|unit| (unit, version, manifest)))
    }

    async fn save_resolved(
        &self,
        previous: &Unit,
        mut updated: Unit,
        version: &FirmwareTag,
        manifest: &Manifest,
        settings: &RevisionSettings,
    ) -> Result<Option<Unit>, ApplicationError> {
        if updated.cipher_env_dict.is_some() {
            let environment = self.environments.assemble_with_intervals(
                &updated,
                manifest,
                &version.tag_name,
                Default::default(),
                &settings.intervals,
            )?;
            updated.cipher_env_dict = Some(self.environments.encode(environment, manifest)?);
        }
        let topics = new_topics(manifest);
        updated.last_update_datetime = Utc::now().naive_utc();
        match self
            .environments
            .store
            .save_firmware_revision(previous, &updated, version, topics)
            .await?
        {
            RevisionResult::Saved(unit) => Ok(Some(*unit)),
            RevisionResult::ConcurrentChange => Ok(None),
            RevisionResult::NameConflict => {
                Err(Fault::unit_invalid(ErrorCode::UnitNameNotUnique, "Name is not unique").into())
            }
        }
    }
}

impl<R, W, M, C, K, P, N> ChangeFirmware<R, W, M, C, K, P, N>
where
    R: FirmwareRevisionStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    K: FirmwareCredentials,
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
            let Some((updated, version, manifest)) = self
                .0
                .save(&previous, updated, data.repository_tag_uuid.is_some())
                .await?
            else {
                continue;
            };
            self.0.notifier.reload().await;
            if updated.target_firmware_asset.is_some() {
                match self
                    .0
                    .firmware_update
                    .update(&updated, &version, &manifest, FirmwareRequestOrigin::Manual)
                    .await
                {
                    Ok(()) => {}
                    Err(ApplicationError::Fault(Fault {
                        kind: FaultKind::MqttInvalid,
                        ..
                    })) => {}
                    Err(error) => return Err(error),
                }
                return Ok(store.unit(uuid).await?.unwrap_or(updated));
            }
            return Ok(updated);
        }
    }
}

impl<R, W, M, C, K, P, N> PreviewFirmwareChange<R, W, M, C, K, P, N>
where
    R: FirmwareRevisionStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    K: FirmwareCredentials,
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
        let select_tag = data.repository_tag_uuid.is_some();
        target.revise(data);
        if target.is_auto_update_unit {
            return Err(Fault::unit_invalid(
                ErrorCode::UnitUpdatePreviewManualOnly,
                "Update preview is available for manual updates only",
            )
            .into());
        }
        let row = store
            .find(before.repo_uuid)
            .await?
            .ok_or_else(repository_not_found)?;
        let selected = &self.0.environments.selected;
        let validate_branch = select_tag || before.target_branch != target.target_branch;
        let (to, target_manifest) = self.0.resolve(&row, &target, validate_branch).await?;
        let mut warnings = Vec::new();
        if let Some(uuid) = before
            .selected_repository_tag_uuid
            .filter(|uuid| *uuid != to.uuid)
            && let Some(previous) = selected.tags.tag(before.repo_uuid, uuid).await?
        {
            warnings = SchemaWarning::compare(&selected.read(&previous).await?, &target_manifest);
        }
        Ok(FirmwarePreview {
            selected_tag_name: before.selected_tag_name,
            target_tag_name: to.tag_name,
            warnings,
        })
    }
}

impl<R, W, M, C, K, P, N> SendLatestFirmwareUpdate<R, W, M, C, K, P, N>
where
    R: FirmwareRevisionStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    K: FirmwareCredentials,
    P: SendDeviceMessage,
    N: ProcessorNotifier,
{
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<bool, ApplicationError> {
        let store = &self.0.environments.store;
        loop {
            let previous = owned_unit(store, agent, uuid, &[AgentType::User]).await?;
            let row = store
                .find(previous.repo_uuid)
                .await?
                .ok_or_else(repository_not_found)?;
            let mut latest = previous.clone();
            latest.is_auto_update_unit = true;
            let (version, manifest) = self.0.resolve(&row, &latest, false).await?;
            if !manifest
                .topics(Direction::Input)
                .contains_key(BackendCommand::Update.topic())
            {
                return Err(crate::use_cases::devices::unit_io::unit_io_not_found().into());
            }
            if previous.selected_repository_tag_uuid == Some(version.uuid)
                && previous.selected_tag_revision.as_deref() == Some(&version.revision)
                && previous.selected_asset_available
            {
                return self
                    .0
                    .firmware_update
                    .publish(
                        &previous,
                        &version,
                        &manifest,
                        FirmwareRequestOrigin::Manual,
                    )
                    .await;
            }
            let mut updated = previous.clone();
            if !updated.is_auto_update_unit {
                updated.target_repository_tag_uuid = Some(version.uuid);
            }
            let settings = store.revision_settings().await?;
            let Some(current) = self
                .0
                .save_resolved(&previous, updated, &version, &manifest, &settings)
                .await?
            else {
                continue;
            };
            self.0.notifier.reload().await;
            return self
                .0
                .firmware_update
                .publish(&current, &version, &manifest, FirmwareRequestOrigin::Manual)
                .await;
        }
    }
}

impl<R, W, M, C, K, P, N> UpdateUnitFleet<R, W, M, C, K, P, N>
where
    R: FirmwareRevisionStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    K: FirmwareCredentials,
    P: SendDeviceMessage,
    N: ProcessorNotifier,
{
    pub async fn execute(&self, origin: FirmwareRequestOrigin) -> Result<String, ApplicationError> {
        let AutomaticRevisions { units, manifests } =
            self.0.environments.store.automatic_revisions().await?;
        if units.is_empty() {
            return Ok("Updated 0, failed 0".into());
        }
        let settings = self.0.environments.store.revision_settings().await?;
        let mut parsed = HashMap::new();
        let (mut updated, mut failed) = (0, 0);
        for unit in units {
            let uuid = unit.uuid;
            let result = async {
                let version = unit_firmware_tag(&unit)?;
                let manifest = match parsed.entry(version.uuid) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        let bytes = manifests.get(&version.uuid).ok_or_else(no_selected_tag)?;
                        entry.insert(
                            self.0
                                .environments
                                .selected
                                .documents
                                .parse(bytes.clone())
                                .await?,
                        )
                    }
                };
                self.update_unit(unit, &version, manifest, &settings, origin)
                    .await
            }
            .await;
            match result {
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

    async fn update_unit(
        &self,
        mut unit: Unit,
        initial_tag: &FirmwareTag,
        initial_manifest: &Manifest,
        settings: &RevisionSettings,
        origin: FirmwareRequestOrigin,
    ) -> Result<bool, ApplicationError> {
        let mut refreshed = None;
        loop {
            let (version, manifest) = refreshed
                .as_ref()
                .map_or((initial_tag, initial_manifest), |(tag, manifest)| {
                    (tag, manifest)
                });
            if let Some(updated) = self
                .0
                .save_resolved(&unit, unit.clone(), version, manifest, settings)
                .await?
            {
                self.0.notifier.reload().await;
                if unit.current_repository_tag_uuid != Some(version.uuid) {
                    self.0
                        .firmware_update
                        .update(&updated, version, manifest, origin)
                        .await?;
                }
                return Ok(true);
            }
            let Some(current) = self
                .0
                .environments
                .store
                .unit(unit.uuid)
                .await?
                .filter(|unit| unit.is_auto_update_unit)
            else {
                return Ok(false);
            };
            refreshed = Some(self.0.environments.selected.for_unit(&current).await?);
            unit = current;
        }
    }
}

impl<D: FirmwareScheduler> ScheduleFirmwareFleet<D> {
    pub async fn execute(&self, agent: &Agent) -> Result<Uuid, ApplicationError> {
        let creator = Authorization(agent).user(UserRole::Admin)?.uuid;
        self.0.schedule_firmware_fleet(creator).await
    }
}
