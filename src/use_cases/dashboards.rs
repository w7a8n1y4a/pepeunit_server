pub mod datasource;
pub mod management;
pub mod publication;

use std::future::Future;

use anyhow::Result;
use chrono::NaiveDateTime;
use uuid::Uuid;

use crate::entities::dashboards::{
    Dashboard, DashboardPanel, DashboardPanelView, PanelUnitIoOptions,
};
use crate::use_cases::{
    errors::ApplicationError,
    pagination::{Page, Paged, SortOrder},
};

pub struct DashboardFilter {
    pub search: String,
    pub order: SortOrder,
}

pub struct AttachPanelUnitIo {
    pub unit_io_uuid: Uuid,
    pub panel_uuid: Uuid,
    pub options: PanelUnitIoOptions,
}

pub enum PanelAttachment {
    Attached,
    Duplicate,
    Limit,
    MissingPanel,
}

pub trait DashboardStore: Send + Sync {
    fn insert_dashboard(
        &self,
        dashboard: Dashboard,
    ) -> impl Future<Output = Result<Dashboard, ApplicationError>> + Send;
    fn find_dashboard(&self, uuid: Uuid) -> impl Future<Output = Result<Option<Dashboard>>> + Send;
    fn list_dashboards(
        &self,
        creator: Uuid,
        filter: DashboardFilter,
        page: Page,
    ) -> impl Future<Output = Result<Paged<Dashboard>>> + Send;
    fn delete_dashboard(&self, uuid: Uuid) -> impl Future<Output = Result<()>> + Send;
    fn dashboard_panels(
        &self,
        dashboard: Uuid,
    ) -> impl Future<Output = Result<Vec<DashboardPanelView>>> + Send;
    fn store_dashboard_publication(
        &self,
        dashboard: Dashboard,
    ) -> impl Future<Output = Result<Option<Dashboard>>> + Send;
}

pub trait DashboardPanelStore: Send + Sync {
    fn insert_panel(
        &self,
        panel: DashboardPanel,
    ) -> impl Future<Output = Result<DashboardPanel, ApplicationError>> + Send;
    fn find_panel(&self, uuid: Uuid)
    -> impl Future<Output = Result<Option<DashboardPanel>>> + Send;
    fn delete_panel(&self, uuid: Uuid) -> impl Future<Output = Result<()>> + Send;
    fn maximum_unit_ios_per_panel(&self) -> impl Future<Output = Result<i32>> + Send;
    fn attach_panel_unit_io(
        &self,
        creator: Uuid,
        data: &AttachPanelUnitIo,
        maximum: i32,
        at: NaiveDateTime,
    ) -> impl Future<Output = Result<PanelAttachment>> + Send;
    fn detach_panel_unit_io(
        &self,
        unit_io: Uuid,
        panel: Uuid,
    ) -> impl Future<Output = Result<()>> + Send;
    fn panel_unit_io(
        &self,
        unit_io: Uuid,
        panel: Uuid,
    ) -> impl Future<Output = Result<Option<PanelUnitIoOptions>>> + Send;
}
