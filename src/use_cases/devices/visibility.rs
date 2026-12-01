use std::future::Future;

use anyhow::Result;

use crate::entities::devices::{
    topics::{UnitIo, Visibility},
    unit::Unit,
};
use crate::entities::identity::Agent;
use crate::entities::identity::permissions::{DeviceResource, GrantHolder, ResourceOwners};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;

pub struct DeviceVisibility {
    pub resource: DeviceResource,
    pub level: Visibility,
    pub owners: ResourceOwners,
}

impl From<&Unit> for DeviceVisibility {
    fn from(unit: &Unit) -> Self {
        Self {
            resource: DeviceResource::Unit(unit.uuid),
            level: unit.visibility_level,
            owners: ResourceOwners {
                creator: unit.creator_uuid,
                unit: unit.uuid,
            },
        }
    }
}

impl From<&UnitIo> for DeviceVisibility {
    fn from(io: &UnitIo) -> Self {
        Self {
            resource: DeviceResource::UnitIo(io.uuid),
            level: io.visibility_level,
            owners: ResourceOwners {
                creator: io.creator_uuid,
                unit: io.unit_uuid,
            },
        }
    }
}

pub trait VisibilityGrants: Send + Sync {
    fn has_grant(
        &self,
        holder: GrantHolder,
        resource: DeviceResource,
    ) -> impl Future<Output = Result<bool>> + Send;
}

impl Authorization<'_> {
    pub async fn view_device(
        &self,
        device: DeviceVisibility,
        grants: &impl VisibilityGrants,
    ) -> Result<(), ApplicationError> {
        if device.level == Visibility::Public {
            return Ok(());
        }
        let holder = match self.0 {
            Agent::User(user) => GrantHolder::User(user.uuid),
            Agent::Unit(unit) => GrantHolder::Unit(*unit),
            _ => {
                return Err(Fault::forbidden(
                    ErrorCode::AccessVisibilityLevelNotAllowed,
                    format!("{} visibility level is not allowed", device.level.as_wire()),
                )
                .into());
            }
        };
        if device.level == Visibility::Internal
            || device.owners.owns(holder)
            || grants.has_grant(holder, device.resource).await?
        {
            return Ok(());
        }
        Err(Fault::forbidden(
            ErrorCode::AccessPrivateVisibility,
            "Private visibility level is not allowed",
        )
        .into())
    }
}
