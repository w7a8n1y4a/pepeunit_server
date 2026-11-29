import uuid as uuid_pkg

from sqlalchemy import func, or_
from sqlalchemy.orm import aliased
from sqlmodel import Session, select

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.agent import Agent
from app.entities.identity.enums import AgentType, PermissionEntities
from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.identifiers import UuidEntity
from app.interface_adapters.outbound.postgres.devices.links import (
    LinkRepository,
)
from app.interface_adapters.outbound.postgres.identity.permissions import (
    PermissionRepository,
)
from app.interface_adapters.outbound.postgres.rows.devices.link import LinkRow
from app.interface_adapters.outbound.postgres.rows.devices.unit_io import (
    UnitIORow,
)
from app.interface_adapters.outbound.postgres.shared.queries import (
    apply_enums,
    apply_ilike_search_string,
    apply_offset_and_limit,
    apply_orders_by,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)
from app.use_cases.shared.queries.filters import UnitIOQuery
from app.use_cases.shared.validation.values import is_valid_uuid


class UnitIORepository(BaseRepository[UnitIO, UnitIORow]):
    def __init__(self, db: Session) -> None:
        super().__init__(UnitIORow, UnitIO, db)

    def list_for_unit(self, unit_uuid: uuid_pkg.UUID) -> list[UnitIO]:
        statement = select(UnitIORow).where(UnitIORow.unit_uuid == unit_uuid)
        return [self.to_entity(row) for row in self.db.exec(statement)]

    def stage_sync(
        self,
        created: list[UnitIO],
        updated: list[UnitIO],
        deleted: list[uuid_pkg.UUID],
    ) -> None:
        for io_uuid in deleted:
            row = self.db.get(UnitIORow, io_uuid)
            if row is not None:
                self.db.delete(row)
        for unit_io in updated:
            self.stage_changes(unit_io)
        self.db.flush()
        self.db.add_all(
            UnitIORow(**self.row_values(unit_io)) for unit_io in created
        )

    def get_by_topic(
        self,
        unit_uuid: uuid_pkg.UUID,
        direction: UnitIOTypeEnum,
        topic_name: str,
    ) -> UnitIO | None:
        statement = (
            select(UnitIORow)
            .where(
                UnitIORow.unit_uuid == unit_uuid,
                UnitIORow.topic_name == topic_name,
                UnitIORow.type == direction,
            )
            .limit(1)
        )
        return self.to_entity(self.db.exec(statement).first())

    def get_topic_uuids(
        self, unit_uuid: uuid_pkg.UUID
    ) -> dict[tuple[str, str], uuid_pkg.UUID]:
        statement = select(
            UnitIORow.uuid, UnitIORow.type, UnitIORow.topic_name
        ).where(UnitIORow.unit_uuid == unit_uuid)
        return {
            (direction, name): io_uuid
            for io_uuid, direction, name in self.db.exec(statement)
        }

    def list(
        self, filters: UnitIOQuery, viewer: Agent | None = None
    ) -> tuple[int, list[UnitIO]]:
        query = select(UnitIORow)

        if filters.output_uuid:
            output = aliased(UnitIORow)
            links = (
                select(LinkRow.uuid)
                .join(output, output.uuid == LinkRow.output_uuid)
                .where(
                    LinkRow.input_uuid == UnitIORow.uuid,
                    LinkRow.output_uuid == filters.output_uuid,
                )
            )
            if viewer is not None:
                links = links.where(
                    PermissionRepository.visibility_clause(
                        output, PermissionEntities.UNIT_IO, viewer
                    )
                )
                if viewer.type == AgentType.UNIT:
                    links = links.where(
                        LinkRepository.input_allows_link(UnitIORow)
                    )
            query = query.where(links.correlate(UnitIORow).exists())

        if filters.uuids:
            query = query.where(
                UnitIORow.uuid.in_(
                    [
                        is_valid_uuid(item, UuidEntity.UNIT_IO)
                        for item in filters.uuids
                    ]
                )
            )

        if filters.unit_uuid:
            query = query.where(
                UnitIORow.unit_uuid
                == is_valid_uuid(filters.unit_uuid, UuidEntity.UNIT)
            )

        fields = [UnitIORow.topic_name]
        query = apply_ilike_search_string(query, filters, fields)

        fields = {
            "visibility_level": UnitIORow.visibility_level,
            "type": UnitIORow.type,
        }
        query = apply_enums(query, filters, fields)

        if viewer is not None:
            visible = PermissionRepository.visibility_clause(
                UnitIORow, PermissionEntities.UNIT_IO, viewer
            )
            if filters.output_uuid and viewer.type == AgentType.UNIT:
                visible = or_(
                    visible,
                    LinkRepository.target_of_owned_output(
                        UnitIORow, viewer.uuid, filters.output_uuid
                    ),
                )
            query = query.where(visible)

        fields = {"order_by_create_date": UnitIORow.create_datetime}
        query = apply_orders_by(query, filters, fields)

        count, query = apply_offset_and_limit(self.db, query, filters)
        return count, [self.to_entity(row) for row in self.db.exec(query)]

    def get_public_count(self) -> int:
        return self.db.exec(
            select(func.count())
            .select_from(UnitIORow)
            .where(UnitIORow.visibility_level == VisibilityLevel.PUBLIC.value)
        ).one()
