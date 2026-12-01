use anyhow::Result;
use chrono::Utc;
use uuid::Uuid;

use super::{
    AttachPanelUnitIo, DashboardFilter, DashboardPanelStore, DashboardStore, PanelAttachment,
};
use crate::entities::{
    dashboards::{Dashboard, DashboardPanel, DashboardPanelView, PanelType, PanelUnitIo},
    devices::topics::UnitIo,
    identity::{Agent, UserRole},
    shared::{error_code::ErrorCode, name::NamePolicy},
};
use crate::use_cases::{
    devices::{
        unit::{UnitCatalog, unit_not_found},
        unit_io::{UnitIoStore, unit_io_not_found},
    },
    errors::{ApplicationError, Fault},
    identity::{
        authorization::Authorization, grafana::ensure_grafana_enabled,
        registration::GrafanaAccounts,
    },
    pagination::{PageRequest, Paged},
};

pub struct CreateDashboard<R>(pub R);
pub struct ReadDashboard<R>(pub R);
pub struct ListDashboards<R>(pub R);
pub struct RemoveDashboard<R>(pub R);
pub struct CreateDashboardPanel<R>(pub R);
pub struct ReadDashboardPanels<R>(pub R);
pub struct RemoveDashboardPanel<R>(pub R);
pub struct LinkPanelUnitIo<R>(pub R);
pub struct UnlinkPanelUnitIo<R>(pub R);

impl<R: DashboardStore + GrafanaAccounts> CreateDashboard<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        name: String,
    ) -> Result<Dashboard, ApplicationError> {
        ensure_grafana_enabled(&self.0).await?;
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        if !NamePolicy::allows(&name) {
            return Err(Fault::grafana_invalid(
                ErrorCode::GrafanaNameInvalid,
                "Name is not correct",
            )
            .into());
        }
        self.0
            .insert_dashboard(Dashboard::new(name, creator, Utc::now().naive_utc()))
            .await
    }
}

impl<R: DashboardStore + GrafanaAccounts> ReadDashboard<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<Dashboard, ApplicationError> {
        ensure_grafana_enabled(&self.0).await?;
        read_dashboard(&self.0, agent, uuid).await
    }
}

impl<R: DashboardStore + GrafanaAccounts> ListDashboards<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: DashboardFilter,
        requested: PageRequest,
        maximum: i32,
    ) -> Result<Paged<Dashboard>, ApplicationError> {
        let page = requested.validate(maximum)?;
        ensure_grafana_enabled(&self.0).await?;
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        Ok(self.0.list_dashboards(creator, filter, page).await?)
    }
}

impl<R: DashboardStore + GrafanaAccounts> RemoveDashboard<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<(), ApplicationError> {
        ensure_grafana_enabled(&self.0).await?;
        let dashboard = read_dashboard(&self.0, agent, uuid).await?;
        Ok(self.0.delete_dashboard(dashboard.uuid).await?)
    }
}

pub struct NewDashboardPanel {
    pub dashboard_uuid: Uuid,
    pub title: String,
    pub kind: PanelType,
}

impl<R: DashboardPanelStore + DashboardStore + GrafanaAccounts> CreateDashboardPanel<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        input: NewDashboardPanel,
    ) -> Result<DashboardPanelView, ApplicationError> {
        ensure_grafana_enabled(&self.0).await?;
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        read_dashboard(&self.0, agent, input.dashboard_uuid).await?;
        if !NamePolicy::allows(&input.title) {
            return Err(Fault::grafana_invalid(
                ErrorCode::GrafanaTitleInvalid,
                "Title is not correct",
            )
            .into());
        }
        let panel = DashboardPanel {
            uuid: Uuid::new_v4(),
            kind: input.kind,
            title: input.title,
            create_datetime: Utc::now().naive_utc(),
            creator_uuid: Some(creator),
            dashboard_uuid: input.dashboard_uuid,
        };
        Ok(DashboardPanelView {
            panel: self.0.insert_panel(panel).await?,
            unit_ios: Vec::new(),
        })
    }
}

impl<R: DashboardStore + GrafanaAccounts> ReadDashboardPanels<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<Vec<DashboardPanelView>, ApplicationError> {
        ensure_grafana_enabled(&self.0).await?;
        let dashboard = read_dashboard(&self.0, agent, uuid).await?;
        Ok(self.0.dashboard_panels(dashboard.uuid).await?)
    }
}

impl<R: DashboardPanelStore + GrafanaAccounts> RemoveDashboardPanel<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<(), ApplicationError> {
        ensure_grafana_enabled(&self.0).await?;
        Authorization(agent).user(UserRole::User)?;
        let panel = owned_panel(&self.0, agent, uuid).await?;
        Ok(self.0.delete_panel(panel.uuid).await?)
    }
}

impl<R: DashboardPanelStore + UnitIoStore + UnitCatalog + GrafanaAccounts> LinkPanelUnitIo<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        data: AttachPanelUnitIo,
    ) -> Result<PanelUnitIo, ApplicationError> {
        ensure_grafana_enabled(&self.0).await?;
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        let unit_io = owned_io(&self.0, agent, data.unit_io_uuid).await?;
        owned_panel(&self.0, agent, data.panel_uuid).await?;
        let maximum = self.0.maximum_unit_ios_per_panel().await?;
        match self
            .0
            .attach_panel_unit_io(creator, &data, maximum, Utc::now().naive_utc())
            .await?
        {
            PanelAttachment::Attached => {}
            PanelAttachment::Duplicate => {
                return Err(Fault::grafana_invalid(
                    ErrorCode::GrafanaUnitIoNotUnique,
                    "This UnitIO is not unique for this Panel",
                )
                .into());
            }
            PanelAttachment::Limit => {
                return Err(Fault::grafana_invalid(
                    ErrorCode::GrafanaPanelUnitIoLimit,
                    format!("Limit UnitIO for one panel is {maximum}"),
                )
                .into());
            }
            PanelAttachment::MissingPanel => return Err(panel_not_found().into()),
        }
        let unit = self
            .0
            .unit(unit_io.unit_uuid)
            .await?
            .ok_or_else(unit_not_found)?;
        Ok(PanelUnitIo {
            unit_with_unit_io_name: format!("{}@{}", unit.name, unit_io.topic_name),
            unit_io,
            options: data.options,
        })
    }
}

impl<R: DashboardPanelStore + UnitIoStore + GrafanaAccounts> UnlinkPanelUnitIo<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        unit_io: Uuid,
        panel: Uuid,
    ) -> Result<(), ApplicationError> {
        ensure_grafana_enabled(&self.0).await?;
        Authorization(agent).user(UserRole::User)?;
        owned_io(&self.0, agent, unit_io).await?;
        owned_panel(&self.0, agent, panel).await?;
        Ok(self.0.detach_panel_unit_io(unit_io, panel).await?)
    }
}

pub(super) async fn read_dashboard(
    store: &impl DashboardStore,
    agent: &Agent,
    uuid: Uuid,
) -> Result<Dashboard, ApplicationError> {
    let auth = Authorization(agent);
    auth.user(UserRole::User)?;
    let dashboard = store
        .find_dashboard(uuid)
        .await?
        .ok_or_else(dashboard_not_found)?;
    auth.check_creator(dashboard.creator_uuid, "Dashboard")?;
    Ok(dashboard)
}

async fn owned_panel(
    store: &impl DashboardPanelStore,
    agent: &Agent,
    uuid: Uuid,
) -> Result<DashboardPanel, ApplicationError> {
    let panel = store.find_panel(uuid).await?.ok_or_else(panel_not_found)?;
    Authorization(agent).check_creator(panel.creator_uuid, "DashboardPanel")?;
    Ok(panel)
}

async fn owned_io(
    store: &impl UnitIoStore,
    agent: &Agent,
    uuid: Uuid,
) -> Result<UnitIo, ApplicationError> {
    let unit_io = store.unit_io(uuid).await?.ok_or_else(unit_io_not_found)?;
    Authorization(agent).check_creator(Some(unit_io.creator_uuid), "UnitIO")?;
    Ok(unit_io)
}

pub(super) fn dashboard_not_found() -> Fault {
    Fault::invalid(ErrorCode::DashboardNotFound, "Dashboard does not exist")
}

fn panel_not_found() -> Fault {
    Fault::invalid(
        ErrorCode::DashboardPanelNotFound,
        "DashboardPanel does not exist",
    )
}
