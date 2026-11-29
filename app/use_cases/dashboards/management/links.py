import datetime as dt
import uuid as uuid_pkg

from app.entities.dashboards.assignment import PanelsUnitIOs
from app.entities.dashboards.dashboard import Dashboard
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.dashboards.ports.storage import (
    DashboardPanelStore,
    PanelUnitIOLinks,
)
from app.use_cases.dashboards.shared.commands import AttachPanelUnitIO
from app.use_cases.dashboards.shared.results import PanelUnitIO
from app.use_cases.devices.ports.unit_storage import UnitIOStore, UnitStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import FeatureFlagError, GrafanaError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.validation.values import is_valid_object


class LinkPanelToUnitIO:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        dashboard_panel_repository: DashboardPanelStore,
        panels_unit_ios_repository: PanelUnitIOLinks,
        runtime: InstanceConfiguration,
        unit_io_repository: UnitIOStore,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.dashboard_panel_repository = dashboard_panel_repository
        self.panels_unit_ios_repository = panels_unit_ios_repository
        self.runtime = runtime
        self.unit_io_repository = unit_io_repository
        self.unit_repository = unit_repository

    def execute(self, data: AttachPanelUnitIO) -> PanelUnitIO:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        unit_io = self.unit_io_repository.get(data.unit_io_uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        self.identity.authorization.check_ownership(
            unit_io, [OwnershipType.CREATOR]
        )
        dashboard_panel = self.dashboard_panel_repository.get(
            data.dashboard_panels_uuid
        )
        is_valid_object(dashboard_panel, NotFoundEntity.DASHBOARD_PANEL)
        self.identity.authorization.check_ownership(
            dashboard_panel, [OwnershipType.CREATOR]
        )
        self.check_unique_unit_io_for_panel(dashboard_panel, unit_io)
        self.is_valid_unit_io_in_panel_count(dashboard_panel.uuid)
        panel_unit_io = PanelsUnitIOs(
            is_last_data=data.is_last_data,
            is_forced_to_json=data.is_forced_to_json,
            create_datetime=dt.datetime.now(dt.UTC),
            creator_uuid=self.identity.current_agent.uuid,
            unit_io_uuid=data.unit_io_uuid,
            dashboard_panels_uuid=data.dashboard_panels_uuid,
        )
        panel_unit_io = self.panels_unit_ios_repository.create(panel_unit_io)
        unit = self.unit_repository.get(unit_io.unit_uuid)
        return PanelUnitIO(
            unit_io=unit_io,
            is_last_data=panel_unit_io.is_last_data,
            is_forced_to_json=panel_unit_io.is_forced_to_json,
            unit_with_unit_io_name=unit.name + "@" + unit_io.topic_name,
        )

    def check_unique_unit_io_for_panel(
        self, dashboard_panel: Dashboard, unit_io: UnitIO
    ):
        if self.dashboard_panel_repository.check_unique_unit_io_for_panel(
            dashboard_panel, unit_io
        ):
            msg = "This UnitIO is not unique for this Panel"
            raise GrafanaError(msg, code=ErrorCode.GRAFANA_UNIT_IO_NOT_UNIQUE)

    def is_valid_unit_io_in_panel_count(self, uuid: uuid_pkg.UUID):
        limit = self.runtime.get().pu_datapipe_limit_unit_io_per_one_panel
        if (
            self.dashboard_panel_repository.get_count_unit_for_panel(uuid)
            >= limit
        ):
            msg = f"Limit UnitIO for one panel is {limit}"
            raise GrafanaError(msg, code=ErrorCode.GRAFANA_PANEL_UNIT_IO_LIMIT)


class UnlinkPanelFromUnitIO:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        dashboard_panel_repository: DashboardPanelStore,
        panels_unit_ios_repository: PanelUnitIOLinks,
        runtime: InstanceConfiguration,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.identity = identity
        self.dashboard_panel_repository = dashboard_panel_repository
        self.panels_unit_ios_repository = panels_unit_ios_repository
        self.runtime = runtime
        self.unit_io_repository = unit_io_repository

    def execute(
        self, unit_io_uuid: uuid_pkg.UUID, dashboard_panel_uuid: uuid_pkg.UUID
    ) -> None:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        unit_io = self.unit_io_repository.get(unit_io_uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        self.identity.authorization.check_ownership(
            unit_io, [OwnershipType.CREATOR]
        )
        dashboard_panel = self.dashboard_panel_repository.get(
            dashboard_panel_uuid
        )
        is_valid_object(dashboard_panel, NotFoundEntity.DASHBOARD_PANEL)
        self.identity.authorization.check_ownership(
            dashboard_panel, [OwnershipType.CREATOR]
        )
        self.panels_unit_ios_repository.delete(unit_io, dashboard_panel)
