use std::future::Future;

use anyhow::Result;
use uuid::Uuid;

use crate::entities::identity::permissions::{
    DeviceResource, GrantHolder, PermissionEntity, PermissionGrant, ResourceOwners,
};
use crate::entities::identity::{Agent, UserRole};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::pagination::{Page, PageRequest, Paged};

pub struct GrantRequest {
    pub agent_uuid: Uuid,
    pub agent_type: PermissionEntity,
    pub resource_uuid: Uuid,
    pub resource_type: PermissionEntity,
}

pub struct PermissionFilter {
    pub resource_uuid: Uuid,
    pub resource_type: PermissionEntity,
    pub agent_type: Option<PermissionEntity>,
}

pub trait PermissionStore: Send + Sync {
    fn resource_owners(
        &self,
        resource: DeviceResource,
    ) -> impl Future<Output = Result<Option<ResourceOwners>>> + Send;
    fn permission_agent_exists(
        &self,
        holder: GrantHolder,
    ) -> impl Future<Output = Result<bool>> + Send;
    fn insert_permission(
        &self,
        holder: GrantHolder,
        resource: DeviceResource,
    ) -> impl Future<Output = Result<Option<PermissionGrant>>> + Send;
    fn list_permissions(
        &self,
        resource: DeviceResource,
        agent_type: Option<PermissionEntity>,
        page: Page,
    ) -> impl Future<Output = Result<Paged<PermissionGrant>>> + Send;
    fn permission_for_pair(
        &self,
        agent_uuid: Uuid,
        resource_uuid: Uuid,
    ) -> impl Future<Output = Result<Option<PermissionGrant>>> + Send;
    fn delete_permission(&self, uuid: Uuid) -> impl Future<Output = Result<()>> + Send;
}

pub struct GrantResourcePermission<R>(pub R);
pub struct ListResourcePermissions<R>(pub R);
pub struct RevokeResourcePermission<R>(pub R);

impl<R: PermissionStore> GrantResourcePermission<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        request: GrantRequest,
    ) -> Result<PermissionGrant, ApplicationError> {
        let authorization = Authorization(agent);
        authorization.user(UserRole::User)?;
        let holder = request
            .agent_type
            .holder(request.agent_uuid)
            .ok_or_else(|| {
                Fault::permission_invalid(
                    ErrorCode::PermissionAgentTypeInvalid,
                    format!("Agent type {} is invalid", request.agent_type.as_wire()),
                )
            })?;
        let resource = device_resource(request.resource_type, request.resource_uuid)?;
        let owners = owned_resource(&self.0, &authorization, resource).await?;
        if !self.0.permission_agent_exists(holder).await? {
            return Err(entity_missing(holder.kind()).into());
        }
        if owners.owns(holder) {
            return Err(Fault::permission_invalid(
                ErrorCode::PermissionExists,
                "Permission already exists through ownership",
            )
            .into());
        }
        self.0
            .insert_permission(holder, resource)
            .await?
            .ok_or_else(|| {
                Fault::permission_invalid(ErrorCode::PermissionExists, "Permission already exists")
                    .into()
            })
    }
}

impl<R: PermissionStore> ListResourcePermissions<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: PermissionFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<PermissionGrant>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        let authorization = Authorization(agent);
        authorization.user(UserRole::User)?;
        let resource = device_resource(filter.resource_type, filter.resource_uuid)?;
        owned_resource(&self.0, &authorization, resource).await?;
        Ok(self
            .0
            .list_permissions(resource, filter.agent_type, page)
            .await?)
    }
}

impl<R: PermissionStore> RevokeResourcePermission<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        agent_uuid: Uuid,
        resource_uuid: Uuid,
    ) -> Result<(), ApplicationError> {
        let authorization = Authorization(agent);
        let user = authorization.user(UserRole::User)?;
        let permission = self
            .0
            .permission_for_pair(agent_uuid, resource_uuid)
            .await?
            .ok_or_else(|| {
                Fault::invalid(ErrorCode::PermissionNotFound, "Permission does not exist")
            })?;
        if !matches!(permission.holder, GrantHolder::User(uuid) if uuid == user.uuid) {
            owned_resource(&self.0, &authorization, permission.resource).await?;
        }
        self.0.delete_permission(permission.uuid).await?;
        Ok(())
    }
}

fn device_resource(kind: PermissionEntity, uuid: Uuid) -> Result<DeviceResource, Fault> {
    kind.resource(uuid).ok_or_else(|| {
        Fault::permission_invalid(
            ErrorCode::PermissionResourceTypeInvalid,
            format!("Resource type {} is invalid", kind.as_wire()),
        )
    })
}

fn entity_missing(kind: PermissionEntity) -> Fault {
    let code = match kind {
        PermissionEntity::User => ErrorCode::UserNotFound,
        PermissionEntity::Unit => ErrorCode::UnitNotFound,
        PermissionEntity::UnitIo => ErrorCode::UnitIoNotFound,
    };
    Fault::invalid(code, format!("{} does not exist", kind.as_wire()))
}

async fn owned_resource(
    store: &impl PermissionStore,
    authorization: &Authorization<'_>,
    resource: DeviceResource,
) -> Result<ResourceOwners, ApplicationError> {
    let kind = resource.kind();
    let owners = store
        .resource_owners(resource)
        .await?
        .ok_or_else(|| entity_missing(kind))?;
    authorization.check_creator(Some(owners.creator), kind.as_wire())?;
    Ok(owners)
}
