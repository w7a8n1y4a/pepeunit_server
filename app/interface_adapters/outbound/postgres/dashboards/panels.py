import uuid as uuid_pkg

from sqlmodel import Session, func, select

from app.entities.dashboards.panel import DashboardPanel
from app.entities.devices.unit_io import UnitIO
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import UuidEntity
from app.interface_adapters.outbound.postgres.rows.dashboards.assignment import (
    PanelsUnitIOsRow,
)
from app.interface_adapters.outbound.postgres.rows.dashboards.panel import (
    DashboardPanelRow,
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
from app.use_cases.shared.errors import GrafanaError
from app.use_cases.shared.queries.filters import DashboardPanelQuery
from app.use_cases.shared.validation.values import is_valid_uuid


class DashboardPanelRepository(
    UniqueNameMixin[DashboardPanel],
    BaseRepository[DashboardPanel, DashboardPanelRow],
):
    NAME_ERROR = (GrafanaError, ErrorCode.GRAFANA_TITLE_NOT_UNIQUE)

    def __init__(self, db: Session) -> None:
        super().__init__(DashboardPanelRow, DashboardPanel, db)

    def list(
        self, filters: DashboardPanelQuery
    ) -> tuple[int, list[DashboardPanel]]:
        query = select(DashboardPanelRow)

        if filters.dashboard_uuid:
            query = query.where(
                DashboardPanelRow.dashboard_uuid
                == is_valid_uuid(filters.dashboard_uuid, UuidEntity.DASHBOARD)
            )

        fields = [DashboardPanelRow.title]
        query = apply_ilike_search_string(query, filters, fields)

        fields = {
            "order_by_create_date": DashboardPanelRow.create_datetime,
        }
        query = apply_orders_by(query, filters, fields)

        count, query = apply_offset_and_limit(self.db, query, filters)
        return count, [self.to_entity(row) for row in self.db.exec(query)]

    def get_count_unit_for_panel(self, uuid: uuid_pkg.UUID) -> int:
        return self.db.exec(
            select(func.count())
            .select_from(PanelsUnitIOsRow)
            .where(PanelsUnitIOsRow.dashboard_panels_uuid == uuid)
        ).one()

    def check_unique_unit_io_for_panel(
        self, dashboard_panel: DashboardPanel, unit_io: UnitIO
    ) -> int:
        return self.db.exec(
            select(func.count())
            .select_from(PanelsUnitIOsRow)
            .where(
                PanelsUnitIOsRow.dashboard_panels_uuid == dashboard_panel.uuid,
                PanelsUnitIOsRow.unit_io_uuid == unit_io.uuid,
            )
        ).one()
