import uuid as uuid_pkg
from datetime import UTC, datetime

from fastapi import Depends
from fastapi.params import Query
from sqlalchemy import func, or_
from sqlalchemy.orm import aliased
from sqlmodel import Session, select

from app.configs.db import get_session
from app.domain.link_model import Link
from app.domain.unit_io_model import UnitIO
from app.domain.unit_model import Unit
from app.dto.agent.abc import Agent
from app.dto.enum import (
    AgentType,
    PermissionEntities,
    UuidEntity,
    VisibilityLevel,
)
from app.repositories.base_repository import BaseRepository
from app.repositories.link_repository import LinkRepository
from app.repositories.permission_repository import PermissionRepository
from app.repositories.utils import (
    apply_enums,
    apply_ilike_search_string,
    apply_offset_and_limit,
    apply_orders_by,
)
from app.schemas.pydantic.unit_io import UnitIOFilter
from app.services.utils import get_visibility_level_priority
from app.services.validators import is_valid_uuid


class UnitIORepository(BaseRepository):
    def __init__(self, db: Session = Depends(get_session)) -> None:
        super().__init__(UnitIO, db)

    def synchronize(
        self,
        unit: Unit,
        is_compilable_unit: bool,
        unit_ios: list[UnitIO],
    ) -> Unit:
        existing = (
            self.db.query(UnitIO).filter(UnitIO.unit_uuid == unit.uuid).all()
        )
        visibility = get_visibility_level_priority(unit.visibility_level)
        now = datetime.now(UTC)
        desired = {(item.type, item.topic_name) for item in unit_ios}
        retained = set()
        for item in existing:
            key = (item.type, item.topic_name)
            if key in desired:
                retained.add(key)
                if visibility > get_visibility_level_priority(
                    item.visibility_level
                ):
                    item.visibility_level = unit.visibility_level
                    item.last_update_datetime = now
            else:
                self.db.delete(item)
        self.db.flush()
        added = [
            item
            for item in unit_ios
            if (item.type, item.topic_name) not in retained
        ]
        self.db.add_all(added)
        unit.is_compilable_unit = is_compilable_unit
        unit.last_update_datetime = now
        return unit

    def get_by_topic(
        self, unit_uuid: uuid_pkg.UUID, unit_io: UnitIO
    ) -> UnitIO:
        return (
            self.db.query(UnitIO)
            .filter(
                UnitIO.unit_uuid == unit_uuid,
                UnitIO.topic_name == unit_io.topic_name,
                UnitIO.type == unit_io.type,
            )
            .first()
        )

    def get_topic_uuids(
        self, unit_uuid: uuid_pkg.UUID
    ) -> dict[tuple[str, str], uuid_pkg.UUID]:
        statement = select(UnitIO.uuid, UnitIO.type, UnitIO.topic_name).where(
            UnitIO.unit_uuid == unit_uuid
        )
        return {
            (direction, name): io_uuid
            for io_uuid, direction, name in self.db.exec(statement)
        }

    def list(
        self, filters: UnitIOFilter, viewer: Agent | None = None
    ) -> tuple[int, list[UnitIO]]:
        query = self.db.query(UnitIO)

        if filters.output_uuid:
            output = aliased(UnitIO)
            links = (
                select(Link.uuid)
                .join(output, output.uuid == Link.output_uuid)
                .where(
                    Link.input_uuid == UnitIO.uuid,
                    Link.output_uuid == filters.output_uuid,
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
                        LinkRepository.input_allows_link(UnitIO)
                    )
            query = query.filter(links.correlate(UnitIO).exists())

        filters.uuids = (
            filters.uuids.default
            if isinstance(filters.uuids, Query)
            else filters.uuids
        )
        if filters.uuids:
            query = query.filter(
                UnitIO.uuid.in_(
                    [
                        is_valid_uuid(item, UuidEntity.UNIT_IO)
                        for item in filters.uuids
                    ]
                )
            )

        if filters.unit_uuid:
            query = query.filter(
                UnitIO.unit_uuid
                == is_valid_uuid(filters.unit_uuid, UuidEntity.UNIT)
            )

        fields = [UnitIO.topic_name]
        query = apply_ilike_search_string(query, filters, fields)

        fields = {
            "visibility_level": UnitIO.visibility_level,
            "type": UnitIO.type,
        }
        query = apply_enums(query, filters, fields)

        if viewer is not None:
            visible = PermissionRepository.visibility_clause(
                UnitIO, PermissionEntities.UNIT_IO, viewer
            )
            if filters.output_uuid and viewer.type == AgentType.UNIT:
                visible = or_(
                    visible,
                    LinkRepository.target_of_owned_output(
                        UnitIO, viewer.uuid, filters.output_uuid
                    ),
                )
            query = query.filter(visible)

        fields = {"order_by_create_date": UnitIO.create_datetime}
        query = apply_orders_by(query, filters, fields)

        count, query = apply_offset_and_limit(query, filters)
        return count, query.all()

    def get_public_count(self) -> int:
        return self.db.exec(
            select(func.count())
            .select_from(UnitIO)
            .where(UnitIO.visibility_level == VisibilityLevel.PUBLIC.value)
        ).one()
