use std::future::Future;
use std::sync::Arc;

use anyhow::Result;
use uuid::Uuid;

use crate::entities::devices::{
    topics::UnitIo,
    unit::{Unit, UnitOverview, UnitStatusFilter},
};
use crate::entities::identity::{Agent, AgentType, UserRole};
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::pagination::{Page, PageRequest, Paged, SortOrder};

pub struct UnitWithIo {
    pub unit: Unit,
    pub unit_ios: Vec<UnitIo>,
}

pub enum IncludedIo {
    Omit,
    OutputsTo(Uuid),
    Matching {
        uuids: Vec<Uuid>,
        directions: Vec<String>,
    },
}

pub struct UnitListFilter {
    pub uuids: Vec<Uuid>,
    pub creator: Option<Uuid>,
    pub dashboard_shared: bool,
    pub repo: Option<Uuid>,
    pub auto_update: Option<bool>,
    pub status: Option<UnitStatusFilter>,
    pub visibility: Vec<String>,
    pub search: String,
    pub create_order: SortOrder,
    pub update_order: SortOrder,
    pub name_order: SortOrder,
    pub included_io: IncludedIo,
}

pub trait UnitListStore: Send + Sync {
    fn list_units(
        &self,
        filter: &UnitListFilter,
        viewer: &Agent,
        reserved_inputs: &[String],
        page: Page,
    ) -> impl Future<Output = Result<Paged<UnitWithIo>>> + Send;

    fn unit_overview(&self, creator: Uuid) -> impl Future<Output = Result<UnitOverview>> + Send;
}

pub struct ReadUnitOverview<'a, R>(pub &'a R);

impl<R: UnitListStore> ReadUnitOverview<'_, R> {
    pub async fn execute(&self, agent: &Agent) -> Result<UnitOverview, ApplicationError> {
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        Ok(self.0.unit_overview(creator).await?)
    }
}

pub struct ListUnits<R> {
    pub units: R,
    pub reserved_inputs: Arc<[String]>,
}

impl<R: UnitListStore> ListUnits<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: UnitListFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<UnitWithIo>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        let authorization = Authorization(agent);
        if filter.dashboard_shared {
            authorization.user(UserRole::User)?;
        } else {
            authorization.require(&[AgentType::Bot, AgentType::User, AgentType::Unit])?;
        }
        Ok(self
            .units
            .list_units(&filter, agent, &self.reserved_inputs, page)
            .await?)
    }
}
