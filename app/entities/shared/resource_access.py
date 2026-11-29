import uuid as uuid_pkg

from app.entities.devices.unit import Unit
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.agent import Agent
from app.entities.identity.enums import AgentType, PermissionEntities
from app.entities.shared.enums import VisibilityLevel


class ResourceAccess:
    @staticmethod
    def visible_levels(agent_type: AgentType) -> tuple[VisibilityLevel, ...]:
        if agent_type == AgentType.BACKEND:
            return tuple(VisibilityLevel)
        if agent_type in (AgentType.USER, AgentType.UNIT):
            return VisibilityLevel.PUBLIC, VisibilityLevel.INTERNAL
        return (VisibilityLevel.PUBLIC,)

    @staticmethod
    def owner_uuid(
        resource: Unit | UnitIO, viewer: AgentType
    ) -> uuid_pkg.UUID | None:
        if viewer == AgentType.USER:
            return resource.creator_uuid
        return (
            resource.unit_uuid
            if isinstance(resource, UnitIO)
            else resource.uuid
        )

    @staticmethod
    def resource_type(resource: Unit | UnitIO) -> PermissionEntities:
        if isinstance(resource, UnitIO):
            return PermissionEntities.UNIT_IO
        return PermissionEntities.UNIT

    @classmethod
    def can_view_without_grant(
        cls, resource: Unit | UnitIO, agent: Agent
    ) -> bool:
        if resource.visibility_level in cls.visible_levels(agent.type):
            return True
        return (
            cls.can_have_private_grant(resource, agent)
            and cls.owner_uuid(resource, agent.type) == agent.uuid
        )

    @staticmethod
    def can_have_private_grant(resource: Unit | UnitIO, agent: Agent) -> bool:
        return (
            resource.visibility_level == VisibilityLevel.PRIVATE
            and agent.type in (AgentType.USER, AgentType.UNIT)
        )
