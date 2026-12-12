use std::future::Future;

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::entities::{
    identity::{Agent, UserRole},
    instances::dashboard::{
        DashboardLogLevel, DashboardLogSource, DashboardLogView, DashboardLogs, DashboardMetric,
        DashboardWindow, MetricGroup,
    },
};
use crate::use_cases::{errors::ApplicationError, identity::authorization::Authorization};

#[derive(Serialize)]
pub struct DashboardStatus {
    pub prometheus: bool,
}

#[derive(Serialize)]
pub struct DashboardMonitoring {
    pub metrics: Vec<DashboardMetric>,
    pub status: DashboardStatus,
}

pub struct DashboardLogFilter {
    pub window: DashboardWindow,
    pub source: DashboardLogSource,
    pub search: Option<String>,
    pub container: Option<String>,
    pub levels: Vec<DashboardLogLevel>,
    pub view: Option<DashboardLogView>,
}

impl DashboardLogFilter {
    pub const SEARCH_LIMIT: usize = 200;
    pub const CONTAINER_LIMIT: usize = 128;
    pub const LEVELS_LIMIT: usize = 64;
    pub const ENTRY_LIMIT: usize = 200;
    pub const GROUP_LIMIT: usize = 30;
}

pub trait DashboardMetricSource: Send + Sync {
    fn metrics(
        &self,
        window: DashboardWindow,
        group: Option<MetricGroup>,
        end: DateTime<Utc>,
    ) -> impl Future<Output = Vec<DashboardMetric>> + Send;
}

pub trait DashboardLogsSource: Send + Sync {
    fn logs(
        &self,
        filter: DashboardLogFilter,
        end: DateTime<Utc>,
    ) -> impl Future<Output = Result<DashboardLogs>> + Send;
}

pub struct ReadDashboardMonitoring<S>(pub S);

impl<S: DashboardMetricSource> ReadDashboardMonitoring<S> {
    pub async fn execute(
        &self,
        agent: &Agent,
        window: DashboardWindow,
        group: Option<MetricGroup>,
        now: DateTime<Utc>,
    ) -> Result<DashboardMonitoring, ApplicationError> {
        Authorization(agent).user(UserRole::Admin)?;
        let metrics = self.0.metrics(window, group, now).await;
        let status = DashboardStatus {
            prometheus: metrics.iter().any(|metric| metric.available),
        };
        Ok(DashboardMonitoring { metrics, status })
    }
}

pub struct ReadDashboardLogs<S>(pub S);

impl<S: DashboardLogsSource> ReadDashboardLogs<S> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: DashboardLogFilter,
        now: DateTime<Utc>,
    ) -> Result<DashboardLogs, ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        Ok(self.0.logs(filter, now).await?)
    }
}
