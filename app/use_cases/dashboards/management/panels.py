import datetime as dt
import uuid as uuid_pkg

from app.entities.dashboards.panel import DashboardPanel
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.entities.shared.name import NamePolicy
from app.use_cases.dashboards.ports.storage import (
    DashboardPanelStore,
    DashboardStore,
)
from app.use_cases.dashboards.shared.commands import CreatePanel
from app.use_cases.dashboards.shared.results import DashboardPanels
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import FeatureFlagError, GrafanaError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.validation.values import is_valid_object


class CreateDashboardPanel:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        dashboard_panel_repository: DashboardPanelStore,
        dashboard_repository: DashboardStore,
        name_policy: NamePolicy,
        runtime: InstanceConfiguration,
    ) -> None:
        self.identity = identity
        self.dashboard_panel_repository = dashboard_panel_repository
        self.dashboard_repository = dashboard_repository
        self.name_policy = name_policy
        self.runtime = runtime

    def execute(self, data: CreatePanel) -> DashboardPanel:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        dashboard = self.dashboard_repository.get(data.dashboard_uuid)
        is_valid_object(dashboard, NotFoundEntity.DASHBOARD)
        self.identity.authorization.check_ownership(
            dashboard, [OwnershipType.CREATOR]
        )
        if not self.name_policy.allows(data.title):
            msg = "Title is not correct"
            raise GrafanaError(msg, code=ErrorCode.GRAFANA_TITLE_INVALID)
        dashboard_panel = DashboardPanel(
            title=data.title,
            type=data.type,
            create_datetime=dt.datetime.now(dt.UTC),
            creator_uuid=self.identity.current_agent.uuid,
            dashboard_uuid=data.dashboard_uuid,
        )
        return self.dashboard_panel_repository.create(dashboard_panel)


class ReadDashboardPanels:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        dashboard_repository: DashboardStore,
        runtime: InstanceConfiguration,
    ) -> None:
        self.identity = identity
        self.dashboard_repository = dashboard_repository
        self.runtime = runtime

    def execute(self, uuid: uuid_pkg.UUID) -> DashboardPanels:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        dashboard = self.dashboard_repository.get(uuid)
        is_valid_object(dashboard, NotFoundEntity.DASHBOARD)
        self.identity.authorization.check_ownership(
            dashboard, [OwnershipType.CREATOR]
        )
        count, panels = self.dashboard_repository.get_dashboard_panels(uuid)
        return DashboardPanels(count=count, panels=panels)


class RemoveDashboardPanel:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        dashboard_panel_repository: DashboardPanelStore,
        runtime: InstanceConfiguration,
    ) -> None:
        self.identity = identity
        self.dashboard_panel_repository = dashboard_panel_repository
        self.runtime = runtime

    def execute(self, uuid: uuid_pkg.UUID) -> None:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        dashboard_panel = self.dashboard_panel_repository.get(uuid)
        is_valid_object(dashboard_panel, NotFoundEntity.DASHBOARD_PANEL)
        self.identity.authorization.check_ownership(
            dashboard_panel, [OwnershipType.CREATOR]
        )
        self.dashboard_panel_repository.delete(dashboard_panel.uuid)
