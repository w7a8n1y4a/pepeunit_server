import uuid as uuid_pkg

from fastapi import Depends
from sqlalchemy import and_, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import InstrumentedAttribute
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.sql.selectable import Exists
from sqlmodel import Session

from app.configs.db import get_session
from app.configs.error_codes import ErrorCode
from app.configs.errors import CustomPermissionError
from app.domain.permission_model import Permission, PermissionBaseType
from app.domain.unit_io_model import UnitIO
from app.domain.unit_model import Unit
from app.domain.user_model import User
from app.dto.agent.abc import Agent
from app.dto.enum import AgentType, PermissionEntities, VisibilityLevel
from app.repositories.base_repository import BaseRepository
from app.repositories.utils import apply_offset_and_limit
from app.schemas.pydantic.permission import PermissionFilter


class PermissionRepository(BaseRepository):
    def __init__(self, db: Session = Depends(get_session)) -> None:
        super().__init__(Permission, db)

    def get_for_pair(
        self, agent_uuid: uuid_pkg.UUID, resource_uuid: uuid_pkg.UUID
    ) -> Permission | None:
        return (
            self.db.query(Permission)
            .filter(
                or_(
                    Permission.agent_user_uuid == agent_uuid,
                    Permission.agent_unit_uuid == agent_uuid,
                ),
                or_(
                    Permission.resource_unit_uuid == resource_uuid,
                    Permission.resource_unit_io_uuid == resource_uuid,
                ),
            )
            .first()
        )

    def get_agent(self, base_permission: PermissionBaseType) -> User | Unit:
        model = (
            User
            if base_permission.agent_type == PermissionEntities.USER
            else Unit
        )
        return self.db.get(model, base_permission.agent_uuid)

    def get_resource(
        self, base_permission: PermissionBaseType
    ) -> Unit | UnitIO:
        model = (
            Unit
            if base_permission.resource_type == PermissionEntities.UNIT
            else UnitIO
        )
        return self.db.get(model, base_permission.resource_uuid)

    @staticmethod
    def domain_to_base_type(permission: Permission) -> PermissionBaseType:
        return PermissionBaseType(
            uuid=permission.uuid,
            agent_type=permission.agent_type,
            resource_type=permission.resource_type,
            agent_uuid=(
                permission.agent_user_uuid
                if permission.agent_type == PermissionEntities.USER
                else permission.agent_unit_uuid
            ),
            resource_uuid=(
                permission.resource_unit_uuid
                if permission.resource_type == PermissionEntities.UNIT
                else permission.resource_unit_io_uuid
            ),
        )

    def create(
        self, base_permission: PermissionBaseType
    ) -> PermissionBaseType:
        permission = Permission(
            agent_type=base_permission.agent_type,
            resource_type=base_permission.resource_type,
        )
        agent_field = self.agent_field(base_permission.agent_type)
        resource_field = self.resource_field(base_permission.resource_type)
        setattr(permission, agent_field.key, base_permission.agent_uuid)
        setattr(permission, resource_field.key, base_permission.resource_uuid)

        try:
            super().create(permission)
        except IntegrityError as error:
            self.db.rollback()
            if (
                getattr(
                    getattr(error.orig, "diag", None), "constraint_name", None
                )
                != Permission.PAIR_CONSTRAINT
            ):
                raise
            msg = "Permission already exists"
            raise CustomPermissionError(
                msg, code=ErrorCode.PERMISSION_EXISTS
            ) from error
        return self.domain_to_base_type(permission)

    @staticmethod
    def agent_field(agent_type: PermissionEntities) -> InstrumentedAttribute:
        return (
            Permission.agent_user_uuid
            if agent_type == PermissionEntities.USER
            else Permission.agent_unit_uuid
        )

    @staticmethod
    def resource_field(
        resource_type: PermissionEntities,
    ) -> InstrumentedAttribute:
        return (
            Permission.resource_unit_uuid
            if resource_type == PermissionEntities.UNIT
            else Permission.resource_unit_io_uuid
        )

    @staticmethod
    def grant_exists(
        agent_type: PermissionEntities,
        agent_uuid: uuid_pkg.UUID,
        resource_type: PermissionEntities,
        resource_uuid: uuid_pkg.UUID | InstrumentedAttribute,
    ) -> Exists:
        return (
            select(Permission.uuid)
            .where(
                Permission.agent_user_uuid
                == (
                    agent_uuid
                    if agent_type == PermissionEntities.USER
                    else None
                ),
                Permission.agent_unit_uuid
                == (
                    agent_uuid
                    if agent_type == PermissionEntities.UNIT
                    else None
                ),
                Permission.resource_unit_uuid
                == (
                    resource_uuid
                    if resource_type == PermissionEntities.UNIT
                    else None
                ),
                Permission.resource_unit_io_uuid
                == (
                    resource_uuid
                    if resource_type == PermissionEntities.UNIT_IO
                    else None
                ),
            )
            .correlate_except(Permission)
            .exists()
        )

    def get_resource_agents(
        self, filters: PermissionFilter
    ) -> tuple[int, list[PermissionBaseType]]:
        query = self.db.query(Permission).filter(
            self.resource_field(filters.resource_type) == filters.resource_uuid
        )

        if filters.agent_type:
            query = query.filter(Permission.agent_type == filters.agent_type)

        count, query = apply_offset_and_limit(
            query.order_by(Permission.uuid), filters
        )
        return count, [
            self.domain_to_base_type(permission) for permission in query.all()
        ]

    @staticmethod
    def owner_uuid(
        resource: Unit | UnitIO | type[Unit] | type[UnitIO],
        agent_type: AgentType | PermissionEntities,
    ) -> uuid_pkg.UUID | InstrumentedAttribute:
        if agent_type == AgentType.USER:
            return resource.creator_uuid
        return getattr(resource, "unit_uuid", resource.uuid)

    @staticmethod
    def visible_levels(agent_type: AgentType) -> tuple[VisibilityLevel, ...]:
        if agent_type == AgentType.BACKEND:
            return tuple(VisibilityLevel)
        if agent_type in (AgentType.USER, AgentType.UNIT):
            return VisibilityLevel.PUBLIC, VisibilityLevel.INTERNAL
        return (VisibilityLevel.PUBLIC,)

    @classmethod
    def visibility_clause(
        cls,
        entity: type[Unit] | type[UnitIO],
        resource_type: PermissionEntities,
        agent: Agent,
    ) -> ColumnElement[bool]:
        allowed = entity.visibility_level.in_(cls.visible_levels(agent.type))
        if agent.type not in (AgentType.USER, AgentType.UNIT):
            return allowed

        return or_(
            allowed,
            and_(
                entity.visibility_level == VisibilityLevel.PRIVATE,
                or_(
                    cls.owner_uuid(entity, agent.type) == agent.uuid,
                    cls.grant_exists(
                        PermissionEntities(agent.type),
                        agent.uuid,
                        resource_type,
                        entity.uuid,
                    ),
                ),
            ),
        )

    def can_view(self, resource: Unit | UnitIO, agent: Agent) -> bool:
        if resource.visibility_level in self.visible_levels(agent.type):
            return True
        if (
            resource.visibility_level != VisibilityLevel.PRIVATE
            or agent.type
            not in (
                AgentType.USER,
                AgentType.UNIT,
            )
        ):
            return False
        if self.owner_uuid(resource, agent.type) == agent.uuid:
            return True

        resource_type = (
            PermissionEntities.UNIT_IO
            if isinstance(resource, UnitIO)
            else PermissionEntities.UNIT
        )
        return bool(
            self.db.scalar(
                select(
                    self.grant_exists(
                        PermissionEntities(agent.type),
                        agent.uuid,
                        resource_type,
                        resource.uuid,
                    )
                )
            )
        )

    @staticmethod
    def is_valid_agent_type(agent_type: PermissionEntities) -> None:
        if agent_type not in (
            PermissionEntities.USER,
            PermissionEntities.UNIT,
        ):
            msg = f"Agent type {agent_type.value} is invalid"
            raise CustomPermissionError(
                msg, code=ErrorCode.PERMISSION_AGENT_TYPE_INVALID
            )

    @staticmethod
    def is_valid_resource_type(resource_type: PermissionEntities) -> None:
        if resource_type not in (
            PermissionEntities.UNIT,
            PermissionEntities.UNIT_IO,
        ):
            msg = f"Resource type {resource_type.value} is invalid"
            raise CustomPermissionError(
                msg, code=ErrorCode.PERMISSION_RESOURCE_TYPE_INVALID
            )
