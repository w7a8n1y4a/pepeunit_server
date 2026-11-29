import uuid as uuid_pkg

from sqlalchemy import and_, or_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import InstrumentedAttribute
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.sql.selectable import Exists
from sqlmodel import Session, select

from app.entities.devices.unit import Unit
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.agent import Agent
from app.entities.identity.enums import AgentType, PermissionEntities
from app.entities.identity.permission import Permission, PermissionGrant
from app.entities.identity.user import User
from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.resource_access import ResourceAccess
from app.interface_adapters.outbound.postgres.rows.devices.unit import UnitRow
from app.interface_adapters.outbound.postgres.rows.devices.unit_io import (
    UnitIORow,
)
from app.interface_adapters.outbound.postgres.rows.identity.permission import (
    PermissionRow,
)
from app.interface_adapters.outbound.postgres.rows.identity.user import UserRow
from app.interface_adapters.outbound.postgres.shared.queries import (
    apply_offset_and_limit,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)
from app.use_cases.shared.errors import CustomPermissionError
from app.use_cases.shared.queries.filters import PermissionQuery


class PermissionRepository(BaseRepository[Permission, PermissionRow]):
    def __init__(self, db: Session) -> None:
        super().__init__(PermissionRow, Permission, db)

    def get_for_pair(
        self, agent_uuid: uuid_pkg.UUID, resource_uuid: uuid_pkg.UUID
    ) -> Permission | None:
        query = (
            select(PermissionRow)
            .where(
                or_(
                    PermissionRow.agent_user_uuid == agent_uuid,
                    PermissionRow.agent_unit_uuid == agent_uuid,
                ),
                or_(
                    PermissionRow.resource_unit_uuid == resource_uuid,
                    PermissionRow.resource_unit_io_uuid == resource_uuid,
                ),
            )
            .limit(1)
        )
        return self.to_entity(self.db.exec(query).first())

    def get_agent(
        self, base_permission: PermissionGrant
    ) -> User | Unit | None:
        if base_permission.agent_type == PermissionEntities.USER:
            row = self.db.get(UserRow, base_permission.agent_uuid)
            return self.read_entity(row, User) if row is not None else None
        row = self.db.get(UnitRow, base_permission.agent_uuid)
        return self.read_entity(row, Unit) if row is not None else None

    def get_resource(
        self, base_permission: PermissionGrant
    ) -> Unit | UnitIO | None:
        if base_permission.resource_type == PermissionEntities.UNIT:
            row = self.db.get(UnitRow, base_permission.resource_uuid)
            return self.read_entity(row, Unit) if row is not None else None
        row = self.db.get(UnitIORow, base_permission.resource_uuid)
        return self.read_entity(row, UnitIO) if row is not None else None

    def create(self, base_permission: PermissionGrant) -> PermissionGrant:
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
                != PermissionRow.PAIR_CONSTRAINT
            ):
                raise
            msg = "Permission already exists"
            raise CustomPermissionError(
                msg, code=ErrorCode.PERMISSION_EXISTS
            ) from error
        return permission.to_grant()

    @staticmethod
    def agent_field(agent_type: PermissionEntities) -> InstrumentedAttribute:
        return (
            PermissionRow.agent_user_uuid
            if agent_type == PermissionEntities.USER
            else PermissionRow.agent_unit_uuid
        )

    @staticmethod
    def resource_field(
        resource_type: PermissionEntities,
    ) -> InstrumentedAttribute:
        return (
            PermissionRow.resource_unit_uuid
            if resource_type == PermissionEntities.UNIT
            else PermissionRow.resource_unit_io_uuid
        )

    @staticmethod
    def grant_exists(
        agent_type: PermissionEntities,
        agent_uuid: uuid_pkg.UUID,
        resource_type: PermissionEntities,
        resource_uuid: uuid_pkg.UUID | InstrumentedAttribute,
    ) -> Exists:
        return (
            select(PermissionRow.uuid)
            .where(
                PermissionRow.agent_user_uuid
                == (
                    agent_uuid
                    if agent_type == PermissionEntities.USER
                    else None
                ),
                PermissionRow.agent_unit_uuid
                == (
                    agent_uuid
                    if agent_type == PermissionEntities.UNIT
                    else None
                ),
                PermissionRow.resource_unit_uuid
                == (
                    resource_uuid
                    if resource_type == PermissionEntities.UNIT
                    else None
                ),
                PermissionRow.resource_unit_io_uuid
                == (
                    resource_uuid
                    if resource_type == PermissionEntities.UNIT_IO
                    else None
                ),
            )
            .correlate_except(PermissionRow)
            .exists()
        )

    def get_resource_agents(
        self, filters: PermissionQuery
    ) -> tuple[int, list[PermissionGrant]]:
        query = select(PermissionRow).where(
            self.resource_field(filters.resource_type) == filters.resource_uuid
        )

        if filters.agent_type:
            query = query.where(PermissionRow.agent_type == filters.agent_type)

        count, query = apply_offset_and_limit(
            self.db, query.order_by(PermissionRow.uuid), filters
        )
        return count, [
            self.to_entity(row).to_grant() for row in self.db.exec(query)
        ]

    @staticmethod
    def owner_column(
        resource: type[UnitRow] | type[UnitIORow],
        agent_type: AgentType,
    ) -> InstrumentedAttribute:
        if agent_type == AgentType.USER:
            return resource.creator_uuid
        return getattr(resource, "unit_uuid", resource.uuid)

    @classmethod
    def visibility_clause(
        cls,
        entity: type[UnitRow] | type[UnitIORow],
        resource_type: PermissionEntities,
        agent: Agent,
    ) -> ColumnElement[bool]:
        allowed = entity.visibility_level.in_(
            ResourceAccess.visible_levels(agent.type)
        )
        if agent.type not in (AgentType.USER, AgentType.UNIT):
            return allowed

        return or_(
            allowed,
            and_(
                entity.visibility_level == VisibilityLevel.PRIVATE,
                or_(
                    cls.owner_column(entity, agent.type) == agent.uuid,
                    cls.grant_exists(
                        PermissionEntities(agent.type),
                        agent.uuid,
                        resource_type,
                        entity.uuid,
                    ),
                ),
            ),
        )

    def has_grant(
        self,
        agent_type: PermissionEntities,
        agent_uuid: uuid_pkg.UUID,
        resource_type: PermissionEntities,
        resource_uuid: uuid_pkg.UUID,
    ) -> bool:
        return bool(
            self.db.scalar(
                select(
                    self.grant_exists(
                        agent_type, agent_uuid, resource_type, resource_uuid
                    )
                )
            )
        )
