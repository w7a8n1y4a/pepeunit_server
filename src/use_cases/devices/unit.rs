use std::future::Future;

use anyhow::Result;
use chrono::Utc;
use uuid::Uuid;

use super::visibility::VisibilityGrants;
use crate::entities::devices::unit::Unit;
use crate::entities::identity::permissions::{DeviceResource, ResourceOwners};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;

pub trait UnitCatalog: VisibilityGrants {
    fn unit(&self, uuid: Uuid) -> impl Future<Output = Result<Option<Unit>>> + Send;
}

pub struct StoredUnitState {
    pub creator: Uuid,
    pub ciphertext: Option<String>,
}

pub trait UnitOwners: Send + Sync {
    fn unit_owner(&self, uuid: Uuid) -> impl Future<Output = Result<Option<Uuid>>> + Send;
    fn unit_name(&self, uuid: Uuid) -> impl Future<Output = Result<Option<String>>> + Send;
}

pub trait UnitStateStore: UnitOwners {
    fn state_storage(
        &self,
        uuid: Uuid,
    ) -> impl Future<Output = Result<Option<StoredUnitState>>> + Send;
    fn put_state_storage(
        &self,
        uuid: Uuid,
        ciphertext: Option<&str>,
        at: chrono::NaiveDateTime,
    ) -> impl Future<Output = Result<bool>> + Send;
    fn cipher_max_length(&self) -> impl Future<Output = Result<i32>> + Send;
}

pub trait UnitStateCipher: Send + Sync {
    fn encrypt(&self, plain: &str) -> Result<String>;
    fn decrypt(&self, ciphertext: &str) -> Result<String>;
}

pub struct ReadUnit<R>(pub R);
pub struct ReadUnitState<R, C> {
    pub units: R,
    pub cipher: C,
}
pub struct SetUnitState<R, C> {
    pub units: R,
    pub cipher: C,
}

impl<R: UnitCatalog> ReadUnit<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<Unit, ApplicationError> {
        let authorization = Authorization(agent);
        authorization.require(&[AgentType::Bot, AgentType::User, AgentType::Unit])?;
        let unit = self.0.unit(uuid).await?.ok_or_else(unit_not_found)?;
        authorization.view_device((&unit).into(), &self.0).await?;
        Ok(unit)
    }
}

pub(super) async fn owned_unit(
    units: &(impl UnitCatalog + UnitOwners),
    agent: &Agent,
    uuid: Uuid,
    allowed: &[AgentType],
) -> Result<Unit, ApplicationError> {
    Authorization(agent).require(allowed)?;
    let unit = units.unit(uuid).await?.ok_or_else(unit_not_found)?;
    check_unit_ownership(units, agent, uuid, unit.creator_uuid).await?;
    Ok(unit)
}

impl<R: UnitStateStore, C: UnitStateCipher> ReadUnitState<R, C> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<String, ApplicationError> {
        let current = StoredUnitState::owned(&self.units, agent, uuid).await?;
        let state = current
            .ciphertext
            .as_deref()
            .filter(|ciphertext| !ciphertext.is_empty());
        Ok(match state {
            Some(state) => self.cipher.decrypt(state)?,
            None => String::new(),
        })
    }
}

impl<R: UnitStateStore, C: UnitStateCipher> SetUnitState<R, C> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        state: &str,
    ) -> Result<(), ApplicationError> {
        StoredUnitState::owned(&self.units, agent, uuid).await?;
        let ciphertext = if state.is_empty() {
            None
        } else {
            let maximum = self.units.cipher_max_length().await?;
            let length = state.chars().count();
            if length > maximum.max(0) as usize {
                return Err(Fault::cipher_invalid(
                    ErrorCode::CipherContentTooLong,
                    format!("The encryption content is {length} long, although only <= {maximum} is allowed"),
                ).into());
            }
            Some(self.cipher.encrypt(state)?)
        };
        if !self
            .units
            .put_state_storage(uuid, ciphertext.as_deref(), Utc::now().naive_utc())
            .await?
        {
            return Err(unit_not_found().into());
        }
        Ok(())
    }
}

impl StoredUnitState {
    async fn owned(
        units: &impl UnitStateStore,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<Self, ApplicationError> {
        let authorization = Authorization(agent);
        authorization.require(&[AgentType::User, AgentType::Unit])?;
        let current = units
            .state_storage(uuid)
            .await?
            .ok_or_else(unit_not_found)?;
        check_unit_ownership(units, agent, uuid, current.creator).await?;
        Ok(current)
    }
}

pub(super) async fn check_unit_ownership(
    units: &impl UnitOwners,
    agent: &Agent,
    uuid: Uuid,
    creator: Uuid,
) -> Result<(), ApplicationError> {
    check_device_ownership(
        units,
        agent,
        DeviceResource::Unit(uuid),
        ResourceOwners {
            creator,
            unit: uuid,
        },
    )
    .await
}

pub(crate) async fn check_device_ownership(
    units: &impl UnitOwners,
    agent: &Agent,
    resource: DeviceResource,
    owners: ResourceOwners,
) -> Result<(), ApplicationError> {
    Authorization(agent).check_creator(Some(owners.creator), resource.kind().as_wire())?;
    if let Agent::Unit(requester) = agent
        && *requester != owners.unit
    {
        let name = units
            .unit_name(*requester)
            .await?
            .unwrap_or_else(|| requester.to_string());
        return Err(Fault::forbidden(
            ErrorCode::AccessUnitRequestDenied,
            format!("The Unit {name} requesting the information does not have access to it"),
        )
        .into());
    }
    Ok(())
}

pub(crate) fn unit_not_found() -> Fault {
    Fault::invalid(ErrorCode::UnitNotFound, "Unit does not exist")
}
