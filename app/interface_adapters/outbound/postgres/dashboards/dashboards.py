import builtins
import uuid as uuid_pkg
from collections import defaultdict

from sqlmodel import Session, select

from app.entities.dashboards.dashboard import Dashboard
from app.entities.devices.unit_io import UnitIO
from app.entities.shared.error_codes import ErrorCode
from app.interface_adapters.outbound.postgres.rows.dashboards.assignment import (
    PanelsUnitIOsRow,
)
from app.interface_adapters.outbound.postgres.rows.dashboards.dashboard import (
    DashboardRow,
)
from app.interface_adapters.outbound.postgres.rows.dashboards.panel import (
    DashboardPanelRow,
)
from app.interface_adapters.outbound.postgres.rows.devices.unit import UnitRow
from app.interface_adapters.outbound.postgres.rows.devices.unit_io import (
    UnitIORow,
)
from app.interface_adapters.outbound.postgres.shared.queries import (
    apply_ilike_search_string,
    apply_offset_and_limit,
    apply_orders_by,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
    UniqueNameMixin,
)
from app.use_cases.dashboards.shared.results import (
    DashboardPanelView,
    PanelUnitIO,
)
from app.use_cases.shared.errors import GrafanaError
from app.use_cases.shared.queries.filters import DashboardQuery


class DashboardRepository(
    UniqueNameMixin[Dashboard], BaseRepository[Dashboard, DashboardRow]
):
    NAME_ERROR = (GrafanaError, ErrorCode.GRAFANA_NAME_NOT_UNIQUE)

    def __init__(self, db: Session) -> None:
        super().__init__(DashboardRow, Dashboard, db)

    def list(
        self,
        filters: DashboardQuery,
        creator_uuid: uuid_pkg.UUID | None = None,
    ) -> tuple[int, list[Dashboard]]:
        query = select(DashboardRow)

        if creator_uuid:
            query = query.where(DashboardRow.creator_uuid == creator_uuid)

        fields = [DashboardRow.name]
        query = apply_ilike_search_string(query, filters, fields)

        fields = {
            "order_by_create_date": DashboardRow.create_datetime,
        }
        query = apply_orders_by(query, filters, fields)

        count, query = apply_offset_and_limit(self.db, query, filters)
        return count, [self.to_entity(row) for row in self.db.exec(query)]

    def get_dashboard_panels(
        self, uuid: uuid_pkg.UUID
    ) -> tuple[int, builtins.list[DashboardPanelView]]:
        query = (
            select(DashboardPanelRow, PanelsUnitIOsRow, UnitIORow, UnitRow)
            .outerjoin(
                PanelsUnitIOsRow,
                DashboardPanelRow.uuid
                == PanelsUnitIOsRow.dashboard_panels_uuid,
                full=True,
            )
            .outerjoin(
                UnitIORow,
                PanelsUnitIOsRow.unit_io_uuid == UnitIORow.uuid,
                full=True,
            )
            .outerjoin(UnitRow, UnitIORow.unit_uuid == UnitRow.uuid, full=True)
            .where(DashboardPanelRow.dashboard_uuid == uuid)
        )

        panels_dict: dict[uuid_pkg.UUID, dict] = defaultdict(
            lambda: {"panel": None, "unit_ios": []}
        )

        for panel, panel_unit_io, unit_io, unit in self.db.exec(query):
            if panels_dict[panel.uuid]["panel"] is None:
                panels_dict[panel.uuid]["panel"] = panel

            if unit_io:
                panels_dict[panel.uuid]["unit_ios"].append(
                    PanelUnitIO(
                        unit_io=self.read_entity(unit_io, UnitIO),
                        is_last_data=panel_unit_io.is_last_data,
                        is_forced_to_json=panel_unit_io.is_forced_to_json,
                        unit_with_unit_io_name=f"{unit.name}@{unit_io.topic_name}",
                    )
                )

        panels = []
        for data in panels_dict.values():
            panel = data["panel"]
            panels.append(
                DashboardPanelView(
                    uuid=panel.uuid,
                    type=panel.type,
                    title=panel.title,
                    create_datetime=panel.create_datetime,
                    creator_uuid=panel.creator_uuid,
                    dashboard_uuid=panel.dashboard_uuid,
                    unit_ios_for_panel=data["unit_ios"],
                )
            )

        return len(panels), panels
