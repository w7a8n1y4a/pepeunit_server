import uuid as uuid_pkg

from sqlmodel import Session, select

from app.entities.devices.groups.membership import UnitGroupUnit
from app.interface_adapters.outbound.postgres.rows.devices.membership import (
    UnitGroupUnitRow,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)


class UnitGroupUnitRepository(BaseRepository[UnitGroupUnit, UnitGroupUnitRow]):
    def __init__(self, db: Session) -> None:
        super().__init__(UnitGroupUnitRow, UnitGroupUnit, db)

    def get_link(
        self, unit_group_uuid: uuid_pkg.UUID, unit_uuid: uuid_pkg.UUID
    ) -> UnitGroupUnit | None:
        statement = (
            select(UnitGroupUnitRow)
            .where(
                UnitGroupUnitRow.unit_group_uuid == unit_group_uuid,
                UnitGroupUnitRow.unit_uuid == unit_uuid,
            )
            .limit(1)
        )
        return self.to_entity(self.db.exec(statement).first())
