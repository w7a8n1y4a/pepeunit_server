use std::future::Future;

use anyhow::Result;
use uuid::Uuid;

use super::unit::{UnitOwners, check_unit_ownership, unit_not_found};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::shared::error_code::ErrorCode;
use crate::entities::telemetry::logs::{LogTopic, UnitLog};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::pagination::{Page, PageRequest, Paged, SortOrder};

pub struct UnitLogFilter {
    pub uuid: Uuid,
    pub levels: Vec<String>,
    pub order: SortOrder,
}

pub trait UnitLogTopics: Send + Sync {
    fn log_topics(&self, units: &[Uuid]) -> impl Future<Output = Result<Vec<LogTopic>>> + Send;
}

pub trait UnitLogHistory: Send + Sync {
    fn list(
        &self,
        topic: LogTopic,
        levels: Vec<String>,
        order: SortOrder,
        page: Page,
    ) -> impl Future<Output = Result<Paged<UnitLog>>> + Send;
    fn all_logs(
        &self,
        topic: LogTopic,
        maximum: u32,
    ) -> impl Future<Output = Result<Vec<UnitLog>>> + Send;
}

pub trait UnitLogWriter: Send + Sync {
    type Artifact: Send + 'static;

    fn write(&self, logs: Vec<UnitLog>) -> impl Future<Output = Result<Self::Artifact>> + Send;
}

pub struct ExportUnitLogs<U, H, F> {
    pub units: U,
    pub history: H,
    pub writer: F,
    pub maximum_rows: u32,
}

pub struct ListUnitLogs<U, H> {
    pub units: U,
    pub history: H,
}

impl<U: UnitOwners + UnitLogTopics, H: UnitLogHistory, F: UnitLogWriter> ExportUnitLogs<U, H, F> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<(F::Artifact, String), ApplicationError> {
        let topic = owned_log_topic(&self.units, agent, uuid).await?;
        let name = self
            .units
            .unit_name(uuid)
            .await?
            .ok_or_else(unit_not_found)?;
        let logs = match topic {
            Some(topic) => self.history.all_logs(topic, self.maximum_rows + 1).await?,
            None => Vec::new(),
        };
        if logs.len() > self.maximum_rows as usize {
            return Err(Fault::invalid(
                ErrorCode::HttpResultTooLarge,
                "Log export exceeds the instance row limit",
            )
            .into());
        }
        Ok((self.writer.write(logs).await?, format!("{name}.log")))
    }
}

impl<U: UnitOwners + UnitLogTopics, H: UnitLogHistory> ListUnitLogs<U, H> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: UnitLogFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<UnitLog>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        let Some(topic) = owned_log_topic(&self.units, agent, filter.uuid).await? else {
            return Ok(Paged {
                total_count: 0,
                items: Vec::new(),
            });
        };
        Ok(self
            .history
            .list(topic, filter.levels, filter.order, page)
            .await?)
    }
}

async fn owned_log_topic(
    units: &(impl UnitOwners + UnitLogTopics),
    agent: &Agent,
    uuid: Uuid,
) -> Result<Option<LogTopic>, ApplicationError> {
    Authorization(agent).require(&[AgentType::User, AgentType::Unit])?;
    let owner = units.unit_owner(uuid).await?.ok_or_else(unit_not_found)?;
    check_unit_ownership(units, agent, uuid, owner).await?;
    Ok(units.log_topics(&[uuid]).await?.pop())
}
