import uuid as uuid_pkg

from sqlmodel import Session, func, select

from app.entities.devices.groups.group import UnitGroup
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import UuidEntity
from app.interface_adapters.outbound.postgres.rows.devices.group import (
    UnitGroupRow,
)
from app.interface_adapters.outbound.postgres.rows.devices.membership import (
    UnitGroupUnitRow,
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
from app.use_cases.shared.errors import UnitGroupError
from app.use_cases.shared.queries.filters import UnitGroupQuery
from app.use_cases.shared.validation.values import is_valid_uuid


class UnitGroupRepository(
    UniqueNameMixin[UnitGroup], BaseRepository[UnitGroup, UnitGroupRow]
):
    NAME_ERROR = (UnitGroupError, ErrorCode.UNIT_GROUP_NAME_NOT_UNIQUE)

    def __init__(self, db: Session) -> None:
        super().__init__(UnitGroupRow, UnitGroup, db)

    def list(
        self, filters: UnitGroupQuery, creator_uuid: uuid_pkg.UUID
    ) -> tuple[int, list[UnitGroup]]:
        query = select(UnitGroupRow).where(
            UnitGroupRow.creator_uuid == creator_uuid
        )

        if filters.unit_uuid:
            query = query.join(
                UnitGroupUnitRow,
                UnitGroupUnitRow.unit_group_uuid == UnitGroupRow.uuid,
            ).where(
                UnitGroupUnitRow.unit_uuid
                == is_valid_uuid(filters.unit_uuid, UuidEntity.UNIT)
            )

        if filters.uuids:
            query = query.where(
                UnitGroupRow.uuid.in_(
                    [
                        is_valid_uuid(item, UuidEntity.UNIT_GROUP)
                        for item in filters.uuids
                    ]
                )
            )

        query = apply_ilike_search_string(query, filters, [UnitGroupRow.name])

        fields = {
            "order_by_create_date": UnitGroupRow.create_datetime,
            "order_by_group_name": UnitGroupRow.name,
        }
        query = apply_orders_by(query, filters, fields)

        count, query = apply_offset_and_limit(self.db, query, filters)
        return count, [self.to_entity(row) for row in self.db.exec(query)]

    def count_by_creator(self, creator_uuid: uuid_pkg.UUID) -> int:
        return self.db.exec(
            select(func.count())
            .select_from(UnitGroupRow)
            .where(UnitGroupRow.creator_uuid == creator_uuid)
        ).one()
