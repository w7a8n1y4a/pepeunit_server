use std::future::Future;

use anyhow::{Context, Result};
use bytes::Bytes;
use chrono::{NaiveDateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use crate::entities::devices::{
    firmware::{BackendCommand, FirmwareVersion},
    manifest::Manifest,
    topics::Direction,
    unit::{FirmwareUpdateStatus, Unit},
};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::repositories::Repository;
use crate::use_cases::devices::messages::SendDeviceMessage;
use crate::use_cases::devices::unit::{owned_unit, unit_not_found};
use crate::use_cases::devices::unit_io::unit_io_not_found;
use crate::use_cases::devices::unit_logs::UnitLogHistory;
use crate::use_cases::devices::unit_management::{
    ReadSelectedManifest, UnitManagementStore, release_asset,
};
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::repositories::mutation::{CommittedManifestReader, RepositoryFiles};
use crate::use_cases::repositories::{RepositoryWorktrees, repository_not_found};

pub trait FirmwareCommandStore: UnitManagementStore {
    fn record_firmware_request(
        &self,
        unit: Uuid,
        status: FirmwareUpdateStatus,
        error: Option<&str>,
        requested_at: Option<NaiveDateTime>,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub struct SendUnitCommand<R, W, M, H, P> {
    pub store: R,
    pub selected: ReadSelectedManifest<W, M>,
    pub logs: H,
    pub publisher: P,
    pub domain: String,
}

pub struct ListUnitCommands<R>(pub R);

impl<R: UnitManagementStore> ListUnitCommands<R> {
    pub async fn execute(&self, unit: Uuid) -> Result<Vec<BackendCommand>> {
        let topics = self.0.topic_uuids(unit).await?;
        Ok(BackendCommand::ALL
            .into_iter()
            .filter(|command| topics.contains_key(&(Direction::Input, command.topic().into())))
            .collect())
    }
}

#[derive(Serialize)]
struct CommandPayload<'a> {
    command: BackendCommand,
    #[serde(skip_serializing_if = "Option::is_none")]
    pu_commit_version: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compiled_firmware_link: Option<String>,
}

impl<R, W, M, H, P> SendUnitCommand<R, W, M, H, P>
where
    R: FirmwareCommandStore,
    W: RepositoryWorktrees + RepositoryFiles,
    M: CommittedManifestReader,
    H: UnitLogHistory,
    P: SendDeviceMessage,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        command: BackendCommand,
    ) -> Result<bool, ApplicationError> {
        let unit = owned_unit(
            &self.store,
            agent,
            uuid,
            &[AgentType::User, AgentType::Unit],
        )
        .await?;
        let repository = self
            .store
            .find(unit.repo_uuid)
            .await?
            .ok_or_else(repository_not_found)?
            .repository;
        let (version, manifest) = self.selected.execute(&repository, &unit.revision()).await?;
        self.publish(&unit, &repository, &version, &manifest, command)
            .await
    }

    pub(super) async fn update(
        &self,
        uuid: Uuid,
        expected: &FirmwareVersion,
        manifest: &Manifest,
    ) -> Result<(), ApplicationError> {
        let unit = self.store.unit(uuid).await?.ok_or_else(unit_not_found)?;
        let repository = self
            .store
            .find(unit.repo_uuid)
            .await?
            .ok_or_else(repository_not_found)?
            .repository;
        let actual = self
            .selected
            .select_version(&repository, &unit.revision())
            .await?;
        if actual.commit != expected.commit {
            return Ok(());
        }
        self.publish(
            &unit,
            &repository,
            expected,
            manifest,
            BackendCommand::Update,
        )
        .await
        .map(|_| ())
    }

    async fn publish(
        &self,
        unit: &Unit,
        repository: &Repository,
        version: &FirmwareVersion,
        manifest: &Manifest,
        command: BackendCommand,
    ) -> Result<bool, ApplicationError> {
        let name = command.topic();
        let Some(declaration) = manifest.topics(Direction::Input).get(name) else {
            return Ok(false);
        };
        let topics = self.store.topic_uuids(unit.uuid).await?;
        let uuid = topics
            .get(&(Direction::Input, name.into()))
            .ok_or_else(unit_io_not_found)?;
        let updates = command == BackendCommand::Update;
        let compiled_firmware_link = if updates && unit.is_compilable_unit {
            Some(
                release_asset(
                    &self.store,
                    repository,
                    version,
                    unit.target_firmware_platform.as_deref(),
                )?
                .link,
            )
        } else {
            None
        };
        let payload = Bytes::from(
            serde_json::to_vec(&CommandPayload {
                command,
                pu_commit_version: updates.then_some(version.commit.as_str()),
                compiled_firmware_link,
            })
            .context("Encode a Unit command")?,
        );
        if command == BackendCommand::LogSync {
            self.logs.clear_logs(unit.uuid).await?;
        }
        let qos = declaration
            .qos
            .unwrap_or_default()
            .try_into()
            .context("Invalid command QoS")?;
        let topic = format!("{}/{uuid}", self.domain);
        let published = self.publisher.send(&topic, payload, qos).await;
        if updates {
            match &published {
                Ok(()) => {
                    self.store
                        .record_firmware_request(
                            unit.uuid,
                            FirmwareUpdateStatus::RequestSent,
                            None,
                            Some(Utc::now().naive_utc()),
                        )
                        .await?
                }
                Err(error) => {
                    self.store
                        .record_firmware_request(
                            unit.uuid,
                            FirmwareUpdateStatus::Error,
                            Some(&format!("MQTT Error: {error}")),
                            None,
                        )
                        .await?
                }
            }
        }
        published.map(|()| true).map_err(Into::into)
    }
}
