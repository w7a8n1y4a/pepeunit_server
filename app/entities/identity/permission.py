import uuid as uuid_pkg
from dataclasses import dataclass, field

from app.entities.identity.enums import PermissionEntities


@dataclass(kw_only=True, eq=False)
class Permission:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    agent_type: PermissionEntities
    agent_user_uuid: uuid_pkg.UUID | None = None
    agent_unit_uuid: uuid_pkg.UUID | None = None
    resource_type: PermissionEntities
    resource_unit_uuid: uuid_pkg.UUID | None = None
    resource_unit_io_uuid: uuid_pkg.UUID | None = None

    def to_grant(self) -> PermissionGrant:
        return PermissionGrant(
            uuid=self.uuid,
            agent_type=self.agent_type,
            resource_type=self.resource_type,
            agent_uuid=(
                self.agent_user_uuid
                if self.agent_type == PermissionEntities.USER
                else self.agent_unit_uuid
            ),
            resource_uuid=(
                self.resource_unit_uuid
                if self.resource_type == PermissionEntities.UNIT
                else self.resource_unit_io_uuid
            ),
        )


@dataclass(kw_only=True, slots=True)
class PermissionGrant:
    uuid: uuid_pkg.UUID | None = None
    agent_uuid: uuid_pkg.UUID | None = None
    agent_type: PermissionEntities | None = None
    resource_uuid: uuid_pkg.UUID | None = None
    resource_type: PermissionEntities | None = None

    def supports_agent(self) -> bool:
        return self.agent_type in (
            PermissionEntities.USER,
            PermissionEntities.UNIT,
        )

    @staticmethod
    def supports_resource(resource_type: PermissionEntities | None) -> bool:
        return resource_type in (
            PermissionEntities.UNIT,
            PermissionEntities.UNIT_IO,
        )
