import uuid as uuid_pkg

from sqlmodel import Session

from app.entities.dashboards.assignment import PanelsUnitIOs
from app.entities.dashboards.panel import DashboardPanel
from app.entities.devices.unit_io import UnitIO
from app.interface_adapters.outbound.postgres.rows.dashboards.assignment import (
    PanelsUnitIOsRow,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)


class PanelsUnitIOsRepository(BaseRepository[PanelsUnitIOs, PanelsUnitIOsRow]):
    def __init__(self, db: Session) -> None:
        super().__init__(PanelsUnitIOsRow, PanelsUnitIOs, db)

    def delete(self, unit_io: UnitIO, dashboard_panel: DashboardPanel) -> None:
        (
            self.db.query(PanelsUnitIOsRow)
            .filter(
                PanelsUnitIOsRow.unit_io_uuid == unit_io.uuid,
                PanelsUnitIOsRow.dashboard_panels_uuid == dashboard_panel.uuid,
            )
            .delete()
        )
        self.db.commit()
        self.db.flush()

    def get_by_parent(
        self, unit_uuid: uuid_pkg.UUID, panel_uuid: uuid_pkg.UUID
    ) -> PanelsUnitIOs | None:
        row = (
            self.db.query(PanelsUnitIOsRow)
            .filter(
                PanelsUnitIOsRow.unit_io_uuid == unit_uuid,
                PanelsUnitIOsRow.dashboard_panels_uuid == panel_uuid,
            )
            .first()
        )
        return self.to_entity(row)
