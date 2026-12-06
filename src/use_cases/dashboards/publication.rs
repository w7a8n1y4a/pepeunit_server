use std::future::Future;

use anyhow::{Context, Result};
use chrono::{TimeDelta, Utc};
use serde_json::Value;
use uuid::Uuid;

use super::{
    DashboardStore,
    datasource::DatasourceSample,
    management::{dashboard_not_found, read_dashboard},
};
use crate::entities::{
    dashboards::{Dashboard, DashboardStatus, PanelType, PanelUnitIo},
    identity::Agent,
    shared::error_code::ErrorCode,
    telemetry::data_pipe::Policy,
};
use crate::use_cases::{
    errors::{ApplicationError, Fault},
    identity::{
        accounts::user_not_found,
        grafana::{GrafanaTokens, ensure_grafana_enabled},
        registration::{EnsureGrafanaOrganization, GrafanaAccounts, GrafanaOrganizations},
    },
    pagination::Page,
    telemetry::{
        pipe_documents::{DataPipeDocuments, require_config},
        samples::{SampleFilter, SampleHistory, read_sample_rows},
    },
};

pub struct DashboardTarget {
    pub token: String,
    pub example: Value,
    pub lookback: Option<TimeDelta>,
}

pub struct PublishedPanel {
    pub kind: PanelType,
    pub title: String,
    pub targets: Vec<DashboardTarget>,
}

pub struct DashboardPublication {
    pub url: String,
    pub version: i32,
}

pub trait GrafanaDashboards: GrafanaOrganizations {
    fn publish_dashboard(
        &self,
        organization: &str,
        dashboard: &Dashboard,
        panels: Vec<PublishedPanel>,
    ) -> impl Future<Output = Result<DashboardPublication>> + Send;
}

pub struct PublishDashboard<R, G, H, D, T> {
    pub store: R,
    pub grafana: G,
    pub history: H,
    pub maximum_days: u32,
    pub documents: D,
    pub tokens: T,
}

impl<
    R: GrafanaAccounts + DashboardStore,
    G: GrafanaDashboards,
    H: SampleHistory,
    D: DataPipeDocuments,
    T: GrafanaTokens,
> PublishDashboard<R, G, H, D, T>
{
    const EXAMPLE_SAMPLE_LIMIT: i32 = 1;
    const AGGREGATION_LOOKBACK: TimeDelta = TimeDelta::days(30);

    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<Dashboard, ApplicationError> {
        ensure_grafana_enabled(&self.store).await?;
        let mut dashboard = read_dashboard(&self.store, agent, uuid).await?;
        let panels = self.store.dashboard_panels(uuid).await?;
        if panels.is_empty() {
            return Err(Fault::grafana_invalid(
                ErrorCode::GrafanaDashboardHasNoPanels,
                "Dashboard does not have Panels",
            )
            .into());
        }
        let mut publication = Vec::with_capacity(panels.len());
        for view in panels {
            let mut targets = Vec::with_capacity(view.unit_ios.len());
            for assignment in view.unit_ios {
                targets.push(self.prepare_target(view.panel.uuid, assignment).await?);
            }
            publication.push(PublishedPanel {
                kind: view.panel.kind,
                title: view.panel.title,
                targets,
            });
        }

        dashboard.sync_last_datetime = Some(Utc::now().naive_utc());
        dashboard.sync_error = None;
        let owner = dashboard.creator_uuid.ok_or_else(user_not_found)?;
        let profile = self.store.find(owner).await?.ok_or_else(user_not_found)?;
        let profile =
            EnsureGrafanaOrganization::execute(&self.store, &self.grafana, profile).await?;
        let organization = profile
            .grafana_org_id
            .context("No organization assigned to Grafana user")?;
        match self
            .grafana
            .publish_dashboard(&organization, &dashboard, publication)
            .await
        {
            Ok(published) => {
                dashboard.dashboard_url = Some(published.url);
                dashboard.inc_last_version = Some(published.version);
                dashboard.sync_status = Some(DashboardStatus::Success);
            }
            Err(error) => {
                dashboard.sync_status = Some(DashboardStatus::Error);
                dashboard.sync_error = Some(error.to_string());
            }
        }
        Ok(self
            .store
            .store_dashboard_publication(dashboard)
            .await?
            .ok_or_else(dashboard_not_found)?)
    }

    async fn prepare_target(
        &self,
        panel: Uuid,
        assignment: PanelUnitIo,
    ) -> Result<DashboardTarget, ApplicationError> {
        let io = assignment.unit_io;
        if !io.is_data_pipe_active {
            return Err(Fault::grafana_invalid(
                ErrorCode::GrafanaNoActiveDatapipe,
                format!(
                    "{} has no active DataPipe",
                    assignment.unit_with_unit_io_name
                ),
            )
            .into());
        }
        let config = self.documents.load(require_config(&io)?)?;
        let policy = config.policy();
        let records = read_sample_rows(
            &self.history,
            &io,
            SampleFilter::latest(io.uuid, policy),
            Page {
                offset: 0,
                limit: Self::EXAMPLE_SAMPLE_LIMIT,
            },
            self.maximum_days,
        )
        .await?;
        let example = match records.into_iter().next() {
            Some(record) => {
                DatasourceSample::from_record(
                    record,
                    config.input_type(),
                    assignment.options.is_forced_to_json,
                )?
                .value
            }
            None => Value::Null,
        };
        let lookback = match policy {
            Policy::TimeWindow => Some(TimeDelta::seconds(
                config
                    .processing_policy
                    .time_window()
                    .context("Read publication time window")?,
            )),
            Policy::Aggregation => Some(Self::AGGREGATION_LOOKBACK),
            _ => None,
        };
        Ok(DashboardTarget {
            token: self.tokens.grafana_datasource(io.uuid, panel)?,
            example,
            lookback,
        })
    }
}
