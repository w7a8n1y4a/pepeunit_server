use std::future::Future;
use std::sync::Arc;

use anyhow::Result;
use chrono::{NaiveDateTime, Utc};
use uuid::Uuid;

use super::firmware::selected_tag;
use super::manifest::{ManifestFile, TopicSchema, TopicSchemaDocuments};
use super::unit::{UnitCatalog, unit_not_found};
use super::unit_management::ProcessorNotifier;
use super::visibility::VisibilityGrants;
use crate::entities::devices::topics::{Direction, UnitIo, Visibility};
use crate::entities::identity::{Agent, AgentType, UserRole};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::pagination::{Page, PageRequest, Paged, SortOrder};
use crate::use_cases::repositories::RepositoryTags;
use crate::use_cases::telemetry::samples::SampleUnits;

pub struct UnitIoFilter {
    pub uuids: Vec<Uuid>,
    pub unit_uuid: Option<Uuid>,
    pub output_uuid: Option<Uuid>,
    pub dashboard_source: bool,
    pub search: String,
    pub directions: Vec<String>,
    pub visibility: Vec<String>,
    pub order: SortOrder,
}

pub trait UnitIoStore: VisibilityGrants {
    fn unit_io(&self, uuid: Uuid) -> impl Future<Output = Result<Option<UnitIo>>> + Send;
    fn list_unit_ios(
        &self,
        filter: &UnitIoFilter,
        viewer: &Agent,
        reserved_inputs: &[String],
        page: Page,
    ) -> impl Future<Output = Result<Paged<UnitIo>>> + Send;
}

#[derive(Default)]
pub struct UnitIoSettings {
    pub visibility_level: Option<Visibility>,
    pub is_rewritable_input: Option<bool>,
    pub is_data_pipe_active: Option<bool>,
}

pub trait UnitIoSettingsStore: SampleUnits {
    type Pending: PendingUnitIoSettings;

    fn lock_unit_io_settings(
        &self,
        unit: Uuid,
        uuid: Uuid,
    ) -> impl Future<Output = Result<Self::Pending, ApplicationError>> + Send;
}

pub trait PendingUnitIoSettings: Send {
    fn parent_visibility(&self) -> Visibility;
    fn current_visibility(&self) -> Visibility;
    fn commit(
        self,
        settings: &UnitIoSettings,
        updated_at: NaiveDateTime,
    ) -> impl Future<Output = Result<Option<UnitIo>>> + Send;
}

pub struct ReadUnitIo<R>(pub R);

pub struct ReadUnitIoSchema<R, W, D> {
    pub unit_io: ReadUnitIo<R>,
    pub tags: W,
    pub documents: D,
}

pub struct ListUnitIos<R> {
    pub units: R,
    pub reserved_inputs: Arc<[String]>,
}

pub struct ChangeUnitIoSettings<R, P> {
    pub store: R,
    pub notifier: P,
}

impl<R: UnitIoStore> ReadUnitIo<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<UnitIo, ApplicationError> {
        Authorization(agent).require(&[AgentType::Bot, AgentType::User, AgentType::Unit])?;
        let unit_io = self.0.unit_io(uuid).await?.ok_or_else(unit_io_not_found)?;
        Authorization(agent)
            .view_device((&unit_io).into(), &self.0)
            .await?;
        Ok(unit_io)
    }
}

impl<R: UnitIoStore + UnitCatalog, W: RepositoryTags, D: TopicSchemaDocuments>
    ReadUnitIoSchema<R, W, D>
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<TopicSchema, ApplicationError> {
        let io = self.unit_io.execute(agent, uuid).await?;
        let unit = self
            .unit_io
            .0
            .unit(io.unit_uuid)
            .await?
            .ok_or_else(unit_not_found)?;
        let tag = selected_tag(&self.tags, &unit).await?;
        ManifestFile::validate_size(tag.unit_yml_file.len())?;
        self.documents
            .read_topic_schema(tag.unit_yml_file, io.direction, io.topic_name)
            .await?
            .ok_or_else(|| unit_io_not_found().into())
    }
}

impl<R: UnitIoSettingsStore, P: ProcessorNotifier> ChangeUnitIoSettings<R, P> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        settings: UnitIoSettings,
    ) -> Result<UnitIo, ApplicationError> {
        let (_, io) = user_owned_io(&self.store, agent, uuid).await?;
        if settings.is_rewritable_input.is_some() {
            require_direction(&io, Direction::Input)?;
        }
        let change = self.store.lock_unit_io_settings(io.unit_uuid, uuid).await?;
        let visibility = settings
            .visibility_level
            .unwrap_or(change.current_visibility());
        if !change.parent_visibility().allows_child(visibility) {
            return Err(Fault::invalid(
                ErrorCode::UnitVisibilityParentBelowChild,
                "The visibility level of the parent object Unit is lower than that of the child object UnitIO",
            )
            .into());
        }
        let updated = change
            .commit(&settings, Utc::now().naive_utc())
            .await?
            .ok_or_else(unit_io_not_found)?;
        if settings.is_data_pipe_active.is_some() && self.store.data_pipe_enabled().await? {
            self.notifier.reload().await;
        }
        Ok(updated)
    }
}

pub(crate) async fn user_owned_io(
    store: &impl UnitIoStore,
    agent: &Agent,
    uuid: Uuid,
) -> Result<(Uuid, UnitIo), ApplicationError> {
    let authorization = Authorization(agent);
    let user = authorization.user(UserRole::User)?;
    let io = store.unit_io(uuid).await?.ok_or_else(unit_io_not_found)?;
    authorization.check_creator(Some(io.creator_uuid), "UnitIO")?;
    Ok((user.uuid, io))
}

pub(crate) fn unit_io_not_found() -> Fault {
    Fault::invalid(ErrorCode::UnitIoNotFound, "UnitIO does not exist")
}

pub(super) fn require_direction(io: &UnitIo, direction: Direction) -> Result<(), Fault> {
    if io.direction == direction {
        return Ok(());
    }
    let code = match direction {
        Direction::Input => ErrorCode::UnitIoNotInput,
        Direction::Output => ErrorCode::UnitIoNotOutput,
    };
    Err(Fault::unit_io_invalid(
        code,
        format!("This Node {} is not {}", io.uuid, direction.as_wire()),
    ))
}

impl<R: UnitIoStore> ListUnitIos<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: UnitIoFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<UnitIo>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        let authorization = Authorization(agent);
        if filter.dashboard_source {
            authorization.user(UserRole::User)?;
        } else {
            authorization.require(&[AgentType::Bot, AgentType::User, AgentType::Unit])?;
        }
        Ok(self
            .units
            .list_unit_ios(&filter, agent, &self.reserved_inputs, page)
            .await?)
    }
}
