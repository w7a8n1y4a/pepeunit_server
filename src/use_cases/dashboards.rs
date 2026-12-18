pub mod bindings;
pub mod datasource;
pub mod management;
pub mod unit;

use std::future::Future;

use anyhow::Result;
use serde::Deserialize;
use uuid::Uuid;

use crate::entities::dashboards::{Dashboard, DashboardSummary, DashboardTile};
use crate::use_cases::{
    errors::ApplicationError,
    pagination::{Page, Paged, SortOrder},
};

pub struct DashboardFilter {
    pub search: String,
    pub order: SortOrder,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardImport {
    pub name: String,
    pub time_range_seconds: Option<u32>,
    pub refresh_seconds: Option<u32>,
    #[serde(default)]
    pub tiles: Vec<DashboardTile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardUpdate {
    pub name: String,
    pub revision: i32,
    pub time_range_seconds: u32,
    pub refresh_seconds: u32,
    pub tiles: Vec<DashboardTile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardPreview {
    pub time_range_seconds: u32,
    pub tiles: Vec<DashboardTile>,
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
    ) -> impl Future<Output = Result<Paged<DashboardSummary>>> + Send;
    fn delete_dashboard(&self, uuid: Uuid) -> impl Future<Output = Result<()>> + Send;
    fn update_dashboard(
        &self,
        uuid: Uuid,
        creator: Uuid,
        update: DashboardUpdate,
    ) -> impl Future<Output = Result<Dashboard, ApplicationError>> + Send;
    fn maximum_unit_ios_per_panel(&self) -> impl Future<Output = Result<i32>> + Send;
}
