use std::future::Future;

use anyhow::Result;
use uuid::Uuid;

use super::unit::{UnitOwners, check_unit_ownership, unit_not_found};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::telemetry::logs::UnitLog;
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::pagination::{Page, PageRequest, Paged, SortOrder};

pub struct UnitLogFilter {
    pub uuid: Uuid,
    pub levels: Vec<String>,
    pub order: SortOrder,
}

pub trait UnitLogHistory: Send + Sync {
    fn list(
        &self,
        filter: UnitLogFilter,
        page: Page,
    ) -> impl Future<Output = Result<Paged<UnitLog>>> + Send;
    fn all_logs(&self, unit: Uuid) -> impl Future<Output = Result<Vec<UnitLog>>> + Send;
    fn clear_logs(&self, unit: Uuid) -> impl Future<Output = Result<()>> + Send;
}

pub trait UnitLogWriter: Send + Sync {
    type Artifact: Send + 'static;

    fn write(&self, logs: Vec<UnitLog>) -> impl Future<Output = Result<Self::Artifact>> + Send;
}

pub struct ExportUnitLogs<U, H, F> {
    pub units: U,
    pub history: H,
    pub writer: F,
}

pub struct ListUnitLogs<U, H> {
    pub units: U,
    pub history: H,
}

impl<U: UnitOwners, H: UnitLogHistory, F: UnitLogWriter> ExportUnitLogs<U, H, F> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<(F::Artifact, String), ApplicationError> {
        Authorization(agent).require(&[AgentType::User, AgentType::Unit])?;
        let owner = self
            .units
            .unit_owner(uuid)
            .await?
            .ok_or_else(unit_not_found)?;
        check_unit_ownership(&self.units, agent, uuid, owner).await?;
        let name = self
            .units
            .unit_name(uuid)
            .await?
            .ok_or_else(unit_not_found)?;
        let logs = self.history.all_logs(uuid).await?;
        Ok((self.writer.write(logs).await?, format!("{name}.log")))
    }
}

impl<U: UnitOwners, H: UnitLogHistory> ListUnitLogs<U, H> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: UnitLogFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<UnitLog>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        Authorization(agent).require(&[AgentType::User, AgentType::Unit])?;
        let creator = self
            .units
            .unit_owner(filter.uuid)
            .await?
            .ok_or_else(unit_not_found)?;
        check_unit_ownership(&self.units, agent, filter.uuid, creator).await?;
        Ok(self.history.list(filter, page).await?)
    }
}
