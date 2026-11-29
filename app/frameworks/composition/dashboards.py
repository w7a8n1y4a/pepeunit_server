from collections.abc import Callable

from app.frameworks.settings.environment import runtime
from app.use_cases.dashboards.management.dashboards import (
    CreateDashboard,
    ListDashboards,
    ReadDashboard,
    RemoveDashboard,
)
from app.use_cases.dashboards.management.datasource import ReadDatasource
from app.use_cases.dashboards.management.links import (
    LinkPanelToUnitIO,
    UnlinkPanelFromUnitIO,
)
from app.use_cases.dashboards.management.panels import (
    CreateDashboardPanel,
    ReadDashboardPanels,
    RemoveDashboardPanel,
)
from app.use_cases.dashboards.management.publication import PublishDashboard
from app.use_cases.identity.accounts.grafana import EnsureGrafanaOrganization
from app.use_cases.telemetry.data_pipe.validation import DataPipeRestrictions


class DashboardsComposition:
    def dashboards_factories(self) -> dict[type, Callable[[], object]]:
        return {
            CreateDashboard: self.make_create_dashboard,
            ReadDashboard: self.make_read_dashboard,
            ListDashboards: self.make_list_dashboards,
            RemoveDashboard: self.make_remove_dashboard,
            CreateDashboardPanel: self.make_create_dashboard_panel,
            ReadDashboardPanels: self.make_read_dashboard_panels,
            RemoveDashboardPanel: self.make_remove_dashboard_panel,
            LinkPanelToUnitIO: self.make_link_panel_to_unit_io,
            UnlinkPanelFromUnitIO: self.make_unlink_panel_from_unit_io,
            PublishDashboard: self.make_publish_dashboard,
            ReadDatasource: self.make_read_datasource,
        }

    def make_create_dashboard(self) -> CreateDashboard:
        return CreateDashboard(
            identity=self.identity,
            dashboard_repository=self.dashboard_repository,
            name_policy=self.name_policy,
            runtime=runtime,
        )

    def make_read_dashboard(self) -> ReadDashboard:
        return ReadDashboard(
            identity=self.identity,
            dashboard_repository=self.dashboard_repository,
            runtime=runtime,
        )

    def make_list_dashboards(self) -> ListDashboards:
        return ListDashboards(
            identity=self.identity,
            dashboard_repository=self.dashboard_repository,
            runtime=runtime,
        )

    def make_remove_dashboard(self) -> RemoveDashboard:
        return RemoveDashboard(
            identity=self.identity,
            dashboard_repository=self.dashboard_repository,
            runtime=runtime,
        )

    def make_create_dashboard_panel(self) -> CreateDashboardPanel:
        return CreateDashboardPanel(
            identity=self.identity,
            dashboard_panel_repository=self.dashboard_panel_repository,
            dashboard_repository=self.dashboard_repository,
            name_policy=self.name_policy,
            runtime=runtime,
        )

    def make_read_dashboard_panels(self) -> ReadDashboardPanels:
        return ReadDashboardPanels(
            identity=self.identity,
            dashboard_repository=self.dashboard_repository,
            runtime=runtime,
        )

    def make_remove_dashboard_panel(self) -> RemoveDashboardPanel:
        return RemoveDashboardPanel(
            identity=self.identity,
            dashboard_panel_repository=self.dashboard_panel_repository,
            runtime=runtime,
        )

    def make_link_panel_to_unit_io(self) -> LinkPanelToUnitIO:
        return LinkPanelToUnitIO(
            identity=self.identity,
            dashboard_panel_repository=self.dashboard_panel_repository,
            panels_unit_ios_repository=self.panels_unit_ios_repository,
            runtime=runtime,
            unit_io_repository=self.unit_io_repository,
            unit_repository=self.unit_repository,
        )

    def make_unlink_panel_from_unit_io(self) -> UnlinkPanelFromUnitIO:
        return UnlinkPanelFromUnitIO(
            identity=self.identity,
            dashboard_panel_repository=self.dashboard_panel_repository,
            panels_unit_ios_repository=self.panels_unit_ios_repository,
            runtime=runtime,
            unit_io_repository=self.unit_io_repository,
        )

    def make_publish_dashboard(self) -> PublishDashboard:
        return PublishDashboard(
            identity=self.identity,
            dashboard_repository=self.dashboard_repository,
            documents=self.data_pipe_documents,
            ensure_grafana_organization=self.resolve(
                EnsureGrafanaOrganization
            ),
            grafana_repository=self.grafana_repository,
            runtime=runtime,
            samples=self.data_pipe_repository,
            tokens=self.tokens,
        )

    def make_read_datasource(self) -> ReadDatasource:
        return ReadDatasource(
            identity=self.identity,
            data_pipe_restrictions=self.resolve(DataPipeRestrictions),
            documents=self.data_pipe_documents,
            panels_unit_ios_repository=self.panels_unit_ios_repository,
            runtime=runtime,
            samples=self.data_pipe_repository,
            unit_io_repository=self.unit_io_repository,
        )
