use std::future::Future;

use anyhow::{Context, Result};
use bytes::Bytes;
use chrono::{NaiveDateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use super::artifacts::asset_url;
use crate::entities::devices::{
    firmware::{BackendCommand, FirmwareTag},
    manifest::Manifest,
    topics::Direction,
    unit::Unit,
};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::messages::SendDeviceMessage;
use crate::use_cases::devices::unit::owned_unit;
use crate::use_cases::devices::unit_io::unit_io_not_found;
use crate::use_cases::devices::unit_management::{ReadSelectedManifest, UnitManagementStore};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::repositories::RepositoryTags;
use crate::use_cases::repositories::mutation::TaggedManifestReader;

#[derive(Clone, Copy)]
pub enum FirmwareRequestOrigin {
    Manual,
    Automatic,
}

pub trait FirmwareUpdateStore: UnitManagementStore {
    fn start_firmware_request(
        &self,
        unit: &Unit,
        tag: &FirmwareTag,
        requested_at: NaiveDateTime,
        origin: FirmwareRequestOrigin,
    ) -> impl Future<Output = Result<bool>> + Send;

    fn fail_firmware_request(
        &self,
        unit: Uuid,
        requested_at: NaiveDateTime,
        error: &str,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub struct SendFirmwareUpdate<R, W, M, P> {
    pub store: R,
    pub selected: ReadSelectedManifest<W, M>,
    pub publisher: P,
    pub domain: String,
    pub api_base_url: String,
}

#[derive(Serialize)]
struct UpdatePayload<'a> {
    command: BackendCommand,
    pu_tag_version: &'a str,
    asset_url: &'a str,
    asset_name: &'a str,
}

impl<R, W, M, P> SendFirmwareUpdate<R, W, M, P>
where
    R: FirmwareUpdateStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    P: SendDeviceMessage,
{
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<bool, ApplicationError> {
        let unit = owned_unit(
            &self.store,
            agent,
            uuid,
            &[AgentType::User, AgentType::Unit],
        )
        .await?;
        if !unit.selected_asset_available {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoAssetNotFound,
                "The selected tag has no published firmware asset",
            )
            .into());
        }
        let (tag, manifest) = self.selected.for_unit(&unit).await?;
        if !manifest
            .topics(Direction::Input)
            .contains_key(BackendCommand::Update.topic())
        {
            return Err(unit_io_not_found().into());
        }
        self.publish(&unit, &tag, &manifest, FirmwareRequestOrigin::Manual)
            .await
    }

    pub(super) async fn update(
        &self,
        unit: &Unit,
        expected: &FirmwareTag,
        manifest: &Manifest,
        origin: FirmwareRequestOrigin,
    ) -> Result<(), ApplicationError> {
        if unit.selected_repository_tag_uuid != Some(expected.uuid)
            || unit.selected_tag_revision.as_deref() != Some(&expected.revision)
            || !unit.selected_asset_available
        {
            return Ok(());
        }
        self.publish(unit, expected, manifest, origin)
            .await
            .map(|_| ())
    }

    pub(super) async fn publish(
        &self,
        unit: &Unit,
        tag: &FirmwareTag,
        manifest: &Manifest,
        origin: FirmwareRequestOrigin,
    ) -> Result<bool, ApplicationError> {
        let command = BackendCommand::Update;
        let name = command.topic();
        let Some(declaration) = manifest.topics(Direction::Input).get(name) else {
            return Ok(false);
        };
        let topics = self.store.topic_uuids(unit.uuid).await?;
        let uuid = topics
            .get(&(Direction::Input, name.into()))
            .ok_or_else(unit_io_not_found)?;
        let asset_name = super::require_asset_name(unit.target_firmware_asset.as_deref())?;
        let url = asset_url(&self.api_base_url, unit.uuid, tag.uuid, asset_name)?;
        let payload = serde_json::to_vec(&UpdatePayload {
            command,
            pu_tag_version: &tag.tag_name,
            asset_url: url.as_str(),
            asset_name,
        })
        .context("Encode the firmware update")?;
        let payload = Bytes::from(payload);
        let qos = declaration
            .qos
            .unwrap_or_default()
            .try_into()
            .context("Invalid firmware update QoS")?;
        let topic = format!("{}/{uuid}", self.domain);
        let requested_at = Utc::now().naive_utc();
        if !self
            .store
            .start_firmware_request(unit, tag, requested_at, origin)
            .await?
        {
            return Ok(false);
        }
        let published = self.publisher.send(&topic, payload, qos).await;
        if let Err(error) = &published {
            self.store
                .fail_firmware_request(unit.uuid, requested_at, &format!("MQTT Error: {error}"))
                .await?;
        }
        published.map(|()| true).map_err(Into::into)
    }
}
