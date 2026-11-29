import builtins
import uuid as uuid_pkg
from typing import Protocol

from app.entities.dashboards.assignment import PanelsUnitIOs
from app.entities.dashboards.dashboard import Dashboard
from app.entities.dashboards.panel import DashboardPanel
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.user import User
from app.use_cases.dashboards.shared.results import (
    DashboardPanelView,
    DashboardPublicationPanel,
    PublishedDashboard,
)
from app.use_cases.shared.queries.filters import DashboardQuery


class GrafanaGateway(Protocol):
    def create_org_if_not_exists(self, user: User) -> str: ...

    def delete_org(self, org_id: str) -> None: ...

    def ensure_org_member(self, user: User, org_id: str) -> None: ...

    def get_org_name(self, org_id: str) -> str | None: ...

    def rename_org(self, org_id: str, name: str) -> None: ...

    def sync_dashboard(
        self,
        organization_id: str,
        dashboard: Dashboard,
        panels: list[DashboardPublicationPanel],
    ) -> PublishedDashboard: ...


class DashboardStore(Protocol):
    def create(self, obj: Dashboard) -> Dashboard: ...

    def delete(self, uuid: uuid_pkg.UUID) -> None: ...

    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> Dashboard | None: ...

    def get_dashboard_panels(
        self, uuid: uuid_pkg.UUID
    ) -> tuple[int, builtins.list[DashboardPanelView]]: ...

    def list(
        self,
        filters: DashboardQuery,
        creator_uuid: uuid_pkg.UUID | None = None,
    ) -> tuple[int, list[Dashboard]]: ...

    def update(self, uuid: uuid_pkg.UUID, obj: Dashboard) -> Dashboard: ...


class DashboardPanelStore(Protocol):
    def check_unique_unit_io_for_panel(
        self, dashboard_panel: DashboardPanel, unit_io: UnitIO
    ) -> int: ...

    def create(self, obj: DashboardPanel) -> DashboardPanel: ...

    def delete(self, uuid: uuid_pkg.UUID) -> None: ...

    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> DashboardPanel | None: ...

    def get_count_unit_for_panel(self, uuid: uuid_pkg.UUID) -> int: ...


class PanelUnitIOLinks(Protocol):
    def create(self, obj: PanelsUnitIOs) -> PanelsUnitIOs: ...

    def delete(
        self, unit_io: UnitIO, dashboard_panel: DashboardPanel
    ) -> None: ...

    def get_by_parent(
        self, unit_uuid: uuid_pkg.UUID, panel_uuid: uuid_pkg.UUID
    ) -> PanelsUnitIOs | None: ...
