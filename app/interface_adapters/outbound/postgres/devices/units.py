import uuid as uuid_pkg

from pydantic import TypeAdapter
from sqlalchemy import func, or_, text
from sqlalchemy.orm import aliased
from sqlmodel import Session, select
from sqlmodel.sql.expression import Select

from app.entities.devices.unit import Unit
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.agent import Agent
from app.entities.identity.enums import AgentType, PermissionEntities
from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import UuidEntity
from app.interface_adapters.outbound.postgres.devices.links import (
    LinkRepository,
)
from app.interface_adapters.outbound.postgres.identity.permissions import (
    PermissionRepository,
)
from app.interface_adapters.outbound.postgres.rows.devices.link import LinkRow
from app.interface_adapters.outbound.postgres.rows.devices.membership import (
    UnitGroupUnitRow,
)
from app.interface_adapters.outbound.postgres.rows.devices.unit import UnitRow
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
    UniqueNameMixin,
)
from app.use_cases.shared.errors import UnitError
from app.use_cases.shared.queries.filters import (
    UnitGroupMemberQuery,
    UnitQuery,
)
from app.use_cases.shared.validation.values import is_valid_uuid


class UnitRepository(UniqueNameMixin[Unit], BaseRepository[Unit, UnitRow]):
    NAME_ERROR = (UnitError, ErrorCode.UNIT_NAME_NOT_UNIQUE)

    def __init__(self, db: Session) -> None:
        super().__init__(UnitRow, Unit, db)
        self.unit_ios = TypeAdapter(list[UnitIO])

    def list(
        self,
        filters: UnitQuery,
        viewer: Agent | None = None,
        is_include_output_unit_ios: bool = False,
    ) -> tuple[int, list[tuple[Unit, list[UnitIO]]]]:
        if is_include_output_unit_ios:
            query = self.select_units_with_ios(filters, viewer)
        elif viewer is not None:
            query = select(UnitRow).where(
                PermissionRepository.visibility_clause(
                    UnitRow, PermissionEntities.UNIT, viewer
                )
            )
        else:
            query = select(UnitRow)

        if filters.uuids:
            query = query.where(
                UnitRow.uuid.in_(
                    [
                        is_valid_uuid(item, UuidEntity.UNIT)
                        for item in filters.uuids
                    ]
                )
            )

        if filters.creator_uuid:
            query = query.where(
                UnitRow.creator_uuid
                == is_valid_uuid(filters.creator_uuid, UuidEntity.USER)
            )
        if filters.repo_uuid:
            query = query.where(
                UnitRow.repo_uuid
                == is_valid_uuid(
                    filters.repo_uuid,
                    UuidEntity.REPO,
                )
            )
        if filters.is_auto_update_unit is not None:
            query = query.where(
                UnitRow.is_auto_update_unit == filters.is_auto_update_unit
            )

        fields = [UnitRow.name]
        query = apply_ilike_search_string(query, filters, fields)

        fields = {"visibility_level": UnitRow.visibility_level}
        query = apply_enums(query, filters, fields)

        fields = {
            "order_by_create_date": UnitRow.create_datetime,
            "order_by_last_update": UnitRow.last_update_datetime,
            "order_by_unit_name": UnitRow.name,
        }
        query = apply_orders_by(query, filters, fields)

        count, query = apply_offset_and_limit(self.db, query, filters)

        return count, (
            [
                (self.to_entity(row), self.unit_ios.validate_python(ios or []))
                for row, ios in self.db.exec(query)
            ]
            if is_include_output_unit_ios
            else [(self.to_entity(row), []) for row in self.db.exec(query)]
        )

    def select_units_with_ios(
        self, filters: UnitQuery, viewer: Agent | None
    ) -> Select[UnitRow, list[dict[str, object]] | None]:
        unit_io = aliased(UnitIORow, name="included_unit_io")
        ios = (
            select(unit_io.uuid)
            .where(unit_io.unit_uuid == UnitRow.uuid)
            .correlate(UnitRow)
        )
        requested_uuids = filters.unit_io_uuids
        if filters.unit_io_input_uuid:
            input_node = aliased(UnitIORow)
            links = (
                select(LinkRow.uuid)
                .join(input_node, input_node.uuid == LinkRow.input_uuid)
                .where(
                    LinkRow.output_uuid == unit_io.uuid,
                    LinkRow.input_uuid == filters.unit_io_input_uuid,
                )
            )
            if viewer is not None:
                links = links.where(
                    PermissionRepository.visibility_clause(
                        input_node, PermissionEntities.UNIT_IO, viewer
                    )
                )
            ios = ios.where(links.correlate(unit_io).exists())
        else:
            io_types = filters.unit_io_type
            ios = ios.where(unit_io.type.in_(io_types or []))
            if requested_uuids:
                ios = ios.where(unit_io.uuid.in_(requested_uuids))

        unit_predicates = []
        if viewer is not None:
            unit_visible = PermissionRepository.visibility_clause(
                UnitRow, PermissionEntities.UNIT, viewer
            )
            io_visible = PermissionRepository.visibility_clause(
                unit_io, PermissionEntities.UNIT_IO, viewer
            )
            if (
                viewer.type == AgentType.UNIT
                and requested_uuids
                and not filters.unit_io_input_uuid
            ):
                linked = LinkRepository.target_of_owned_output(
                    unit_io, viewer.uuid
                )
                unit_visible = or_(unit_visible, ios.where(linked).exists())
                io_visible = or_(io_visible, linked)

            unit_predicates.append(unit_visible)
            ios = ios.where(io_visible)

        included_ios = ios.with_only_columns(
            func.json_agg(text("included_unit_io")),
            maintain_column_froms=True,
        ).scalar_subquery()
        return select(UnitRow, included_ios).where(
            *unit_predicates, ios.exists()
        )

    def list_for_group(
        self,
        group_uuid: uuid_pkg.UUID,
        filters: UnitGroupMemberQuery,
        viewer: Agent,
    ) -> tuple[int, list[Unit]]:
        query = (
            select(UnitRow)
            .join(UnitGroupUnitRow, UnitGroupUnitRow.unit_uuid == UnitRow.uuid)
            .where(
                UnitGroupUnitRow.unit_group_uuid == group_uuid,
                PermissionRepository.visibility_clause(
                    UnitRow, PermissionEntities.UNIT, viewer
                ),
            )
        )

        query = apply_ilike_search_string(query, filters, [UnitRow.name])

        fields = {"order_by_unit_name": UnitRow.name}
        query = apply_orders_by(query, filters, fields)

        count, query = apply_offset_and_limit(self.db, query, filters)
        return count, [self.to_entity(row) for row in self.db.exec(query)]

    def get_public_count(self) -> int:
        return self.db.exec(
            select(func.count())
            .select_from(UnitRow)
            .where(UnitRow.visibility_level == VisibilityLevel.PUBLIC.value)
        ).one()
