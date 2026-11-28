import uuid as uuid_pkg

from fastapi import Depends
from fastapi.params import Query
from sqlalchemy import func, or_, text
from sqlalchemy.orm import Query as SqlQuery
from sqlalchemy.orm import aliased
from sqlmodel import Session, select

from app.configs.db import get_session
from app.configs.error_codes import ErrorCode
from app.configs.errors import UnitError
from app.domain.link_model import Link
from app.domain.unit_group_unit_model import UnitGroupUnit
from app.domain.unit_io_model import UnitIO
from app.domain.unit_model import Unit
from app.dto.agent.abc import Agent
from app.dto.enum import (
    AgentType,
    PermissionEntities,
    UuidEntity,
    VisibilityLevel,
)
from app.repositories.base_repository import BaseRepository, UniqueNameMixin
from app.repositories.link_repository import LinkRepository
from app.repositories.permission_repository import PermissionRepository
from app.repositories.utils import (
    apply_enums,
    apply_ilike_search_string,
    apply_offset_and_limit,
    apply_orders_by,
    resolve_query_default,
)
from app.schemas.pydantic.unit import UnitFilter
from app.schemas.pydantic.unit_group import UnitGroupMemberFilter
from app.services.validators import is_valid_string_with_rules, is_valid_uuid


class UnitRepository(UniqueNameMixin, BaseRepository):
    def __init__(self, db: Session = Depends(get_session)) -> None:
        super().__init__(Unit, db)

    def stage(self, unit: Unit) -> None:
        self.db.add(unit)
        self.db.flush()

    def list(
        self,
        filters: UnitFilter,
        viewer: Agent | None = None,
        is_include_output_unit_ios: bool = False,
    ) -> tuple[int, list[tuple[Unit, list[dict]]]]:
        query = self.db.query(Unit)
        if is_include_output_unit_ios:
            query = self.include_unit_ios(query, filters, viewer)
        elif viewer is not None:
            query = query.filter(
                PermissionRepository.visibility_clause(
                    Unit, PermissionEntities.UNIT, viewer
                )
            )

        filters.uuids = (
            filters.uuids.default
            if isinstance(filters.uuids, Query)
            else filters.uuids
        )
        if filters.uuids:
            query = query.filter(
                Unit.uuid.in_(
                    [
                        is_valid_uuid(item, UuidEntity.UNIT)
                        for item in filters.uuids
                    ]
                )
            )

        if filters.creator_uuid:
            query = query.filter(
                Unit.creator_uuid
                == is_valid_uuid(filters.creator_uuid, UuidEntity.USER)
            )
        if filters.repo_uuid:
            query = query.filter(
                Unit.repo_uuid
                == is_valid_uuid(
                    filters.repo_uuid,
                    UuidEntity.REPO,
                )
            )
        if filters.is_auto_update_unit is not None:
            query = query.filter(
                Unit.is_auto_update_unit == filters.is_auto_update_unit
            )

        fields = [Unit.name]
        query = apply_ilike_search_string(query, filters, fields)

        fields = {"visibility_level": Unit.visibility_level}
        query = apply_enums(query, filters, fields)

        fields = {
            "order_by_create_date": Unit.create_datetime,
            "order_by_last_update": Unit.last_update_datetime,
            "order_by_unit_name": Unit.name,
        }
        query = apply_orders_by(query, filters, fields)

        count, query = apply_offset_and_limit(query, filters)

        return count, (
            [(item[0], item[1] if item[1] else []) for item in query.all()]
            if is_include_output_unit_ios
            else [(item, []) for item in query.all()]
        )

    def include_unit_ios(
        self, query: SqlQuery, filters: UnitFilter, viewer: Agent | None
    ) -> SqlQuery:
        unit_io = aliased(UnitIO, name="included_unit_io")
        ios = (
            select(unit_io.uuid)
            .where(unit_io.unit_uuid == Unit.uuid)
            .correlate(Unit)
        )
        requested_uuids = resolve_query_default(filters.unit_io_uuids)
        if filters.unit_io_input_uuid:
            input_node = aliased(UnitIO)
            links = (
                select(Link.uuid)
                .join(input_node, input_node.uuid == Link.input_uuid)
                .where(
                    Link.output_uuid == unit_io.uuid,
                    Link.input_uuid == filters.unit_io_input_uuid,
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
            io_types = resolve_query_default(filters.unit_io_type)
            ios = ios.where(unit_io.type.in_(io_types or []))
            if requested_uuids:
                ios = ios.where(unit_io.uuid.in_(requested_uuids))

        if viewer is not None:
            unit_visible = PermissionRepository.visibility_clause(
                Unit, PermissionEntities.UNIT, viewer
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

            query = query.filter(unit_visible)
            ios = ios.where(io_visible)

        return query.filter(ios.exists()).add_columns(
            ios.with_only_columns(
                func.json_agg(text("included_unit_io")),
                maintain_column_froms=True,
            ).scalar_subquery()
        )

    def list_for_group(
        self,
        group_uuid: uuid_pkg.UUID,
        filters: UnitGroupMemberFilter,
        viewer: Agent,
    ) -> tuple[int, list[Unit]]:
        query = (
            self.db.query(Unit)
            .join(UnitGroupUnit, UnitGroupUnit.unit_uuid == Unit.uuid)
            .filter(
                UnitGroupUnit.unit_group_uuid == group_uuid,
                PermissionRepository.visibility_clause(
                    Unit, PermissionEntities.UNIT, viewer
                ),
            )
        )

        query = apply_ilike_search_string(query, filters, [Unit.name])

        fields = {"order_by_unit_name": Unit.name}
        query = apply_orders_by(query, filters, fields)

        count, query = apply_offset_and_limit(query, filters)
        return count, query.all()

    def is_valid_name(self, name: str):
        if not is_valid_string_with_rules(name):
            msg = "Name is not correct"
            raise UnitError(msg, code=ErrorCode.UNIT_NAME_INVALID)

    def get_public_count(self) -> int:
        return self.db.exec(
            select(func.count())
            .select_from(Unit)
            .where(Unit.visibility_level == VisibilityLevel.PUBLIC.value)
        ).one()
