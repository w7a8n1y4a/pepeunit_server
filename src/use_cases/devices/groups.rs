use std::future::Future;

use anyhow::Result;
use chrono::{NaiveDateTime, Utc};
use uuid::Uuid;

use super::unit::{UnitCatalog, unit_not_found};
use crate::entities::devices::{group::UnitGroup, unit::Unit};
use crate::entities::identity::icons::IconContent;
use crate::entities::identity::{Agent, UserRole};
use crate::entities::shared::{error_code::ErrorCode, name::NamePolicy};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::identity::icons::IconImages;
use crate::use_cases::pagination::{Page, PageRequest, Paged, SortOrder};

pub struct GroupFilter {
    pub uuids: Vec<Uuid>,
    pub member: Option<Uuid>,
    pub search: String,
    pub date_order: SortOrder,
    pub name_order: SortOrder,
}

pub struct MemberFilter {
    pub search: String,
    pub order: SortOrder,
}

pub enum GroupRename {
    Updated(UnitGroup),
    Missing,
    NameConflict,
}

pub struct NewUnitGroup {
    pub uuid: Uuid,
    pub name: String,
    pub create_datetime: NaiveDateTime,
    pub creator_uuid: Uuid,
}

#[derive(Clone, Copy)]
pub struct GroupCapacity {
    pub count: i64,
    pub limit: i32,
}

pub enum GroupInsert {
    Created(UnitGroup),
    AtCapacity(GroupCapacity),
    NameConflict,
}

pub trait LockedUnitGroup: Send {
    fn creator(&self) -> Uuid;
    fn delete(self) -> impl Future<Output = Result<()>> + Send;
}

pub trait UnitGroups: Send + Sync {
    type Locked: LockedUnitGroup;

    fn group_capacity(&self, creator: Uuid) -> impl Future<Output = Result<GroupCapacity>> + Send;
    fn insert_group(
        &self,
        group: NewUnitGroup,
        icon: IconContent,
    ) -> impl Future<Output = Result<GroupInsert>> + Send;

    fn group(&self, uuid: Uuid) -> impl Future<Output = Result<Option<UnitGroup>>> + Send;
    fn list_groups(
        &self,
        creator: Uuid,
        filter: GroupFilter,
        page: Page,
    ) -> impl Future<Output = Result<Paged<UnitGroup>>> + Send;
    fn rename_group(
        &self,
        uuid: Uuid,
        name: &str,
    ) -> impl Future<Output = Result<GroupRename>> + Send;
    fn lock_group(&self, uuid: Uuid) -> impl Future<Output = Result<Option<Self::Locked>>> + Send;
}

pub trait UnitGroupMembers: UnitGroups + UnitCatalog {
    fn group_members(
        &self,
        group: Uuid,
        filter: MemberFilter,
        viewer: &Agent,
        page: Page,
    ) -> impl Future<Output = Result<Paged<Unit>>> + Send;
    fn insert_member(&self, group: Uuid, unit: Uuid) -> impl Future<Output = Result<bool>> + Send;
    fn delete_member(&self, group: Uuid, unit: Uuid) -> impl Future<Output = Result<bool>> + Send;
}

pub struct ReadUnitGroup<R>(pub R);
pub struct CreateUnitGroup<R, I> {
    pub groups: R,
    pub images: I,
}
pub struct ListUnitGroups<R>(pub R);
pub struct ChangeUnitGroup<R>(pub R);
pub struct RemoveUnitGroup<R>(pub R);
pub struct ListGroupUnits<R>(pub R);
pub struct AddGroupUnit<R>(pub R);
pub struct RemoveGroupUnit<R>(pub R);

impl<R: UnitGroups> ReadUnitGroup<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<UnitGroup, ApplicationError> {
        owned_group(&self.0, agent, uuid).await
    }
}

impl GroupCapacity {
    pub fn is_full(self) -> bool {
        self.count >= i64::from(self.limit)
    }

    fn fault(self) -> Fault {
        Fault::unit_group_invalid(
            ErrorCode::UnitGroupCountLimit,
            format!("Group count is {}, the limit is {}", self.count, self.limit),
        )
    }
}

impl<R: UnitGroups, I: IconImages> CreateUnitGroup<R, I> {
    pub async fn execute(
        &self,
        agent: &Agent,
        name: String,
    ) -> Result<UnitGroup, ApplicationError> {
        let user = Authorization(agent).user(UserRole::User)?;
        validate_name(&name)?;
        let capacity = self.groups.group_capacity(user.uuid).await?;
        if capacity.is_full() {
            return Err(capacity.fault().into());
        }
        let group = NewUnitGroup {
            uuid: Uuid::new_v4(),
            name,
            creator_uuid: user.uuid,
            create_datetime: Utc::now().naive_utc(),
        };
        let icon = self.images.generate(group.uuid.to_string()).await?;
        match self.groups.insert_group(group, icon).await? {
            GroupInsert::Created(group) => Ok(group),
            GroupInsert::AtCapacity(capacity) => Err(capacity.fault().into()),
            GroupInsert::NameConflict => Err(name_conflict().into()),
        }
    }
}

impl<R: UnitGroups> ListUnitGroups<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: GroupFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<UnitGroup>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        let user = Authorization(agent).user(UserRole::User)?;
        Ok(self.0.list_groups(user.uuid, filter, page).await?)
    }
}

impl<R: UnitGroups> ChangeUnitGroup<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        name: Option<&str>,
    ) -> Result<UnitGroup, ApplicationError> {
        let group = owned_group(&self.0, agent, uuid).await?;
        let Some(name) = name else {
            return Ok(group);
        };
        if !name.is_empty() {
            validate_name(name)?;
        }
        match self.0.rename_group(uuid, name).await? {
            GroupRename::Updated(group) => Ok(group),
            GroupRename::Missing => Err(group_missing().into()),
            GroupRename::NameConflict => Err(name_conflict().into()),
        }
    }
}

impl<R: UnitGroups> RemoveUnitGroup<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<(), ApplicationError> {
        let authorization = Authorization(agent);
        authorization.user(UserRole::User)?;
        let group = self.0.lock_group(uuid).await?.ok_or_else(group_missing)?;
        authorization.check_creator(Some(group.creator()), "UnitGroup")?;
        group.delete().await?;
        Ok(())
    }
}

impl<R: UnitGroupMembers> ListGroupUnits<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        filter: MemberFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<Unit>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        owned_group(&self.0, agent, uuid).await?;
        Ok(self.0.group_members(uuid, filter, agent, page).await?)
    }
}

impl<R: UnitGroupMembers> AddGroupUnit<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        unit: Uuid,
    ) -> Result<(), ApplicationError> {
        owned_group(&self.0, agent, uuid).await?;
        let unit = self.0.unit(unit).await?.ok_or_else(unit_not_found)?;
        Authorization(agent)
            .view_device((&unit).into(), &self.0)
            .await?;
        if !self.0.insert_member(uuid, unit.uuid).await? {
            return Err(Fault::unit_group_invalid(
                ErrorCode::UnitGroupUnitAlreadyInGroup,
                "Unit is already in this group",
            )
            .into());
        }
        Ok(())
    }
}

impl<R: UnitGroupMembers> RemoveGroupUnit<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        unit: Uuid,
    ) -> Result<(), ApplicationError> {
        owned_group(&self.0, agent, uuid).await?;
        if !self.0.delete_member(uuid, unit).await? {
            return Err(Fault::invalid(
                ErrorCode::UnitGroupLinkNotFound,
                "UnitGroupUnit does not exist",
            )
            .into());
        }
        Ok(())
    }
}

async fn owned_group(
    store: &impl UnitGroups,
    agent: &Agent,
    uuid: Uuid,
) -> Result<UnitGroup, ApplicationError> {
    let authorization = Authorization(agent);
    authorization.user(UserRole::User)?;
    let group = store.group(uuid).await?.ok_or_else(group_missing)?;
    authorization.check_creator(Some(group.creator_uuid), "UnitGroup")?;
    Ok(group)
}

fn group_missing() -> Fault {
    Fault::invalid(ErrorCode::UnitGroupNotFound, "UnitGroup does not exist")
}

fn name_conflict() -> Fault {
    Fault::unit_group_invalid(ErrorCode::UnitGroupNameNotUnique, "Name is not unique")
}

fn validate_name(name: &str) -> Result<(), Fault> {
    if NamePolicy::allows(name) {
        return Ok(());
    }
    Err(Fault::unit_group_invalid(
        ErrorCode::UnitGroupNameInvalid,
        "Name is not correct",
    ))
}
