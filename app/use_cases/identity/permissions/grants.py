import uuid as uuid_pkg

from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.identity.permission import PermissionGrant
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity, UuidEntity
from app.entities.shared.resource_access import ResourceAccess
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.permissions.checks import PermissionResources
from app.use_cases.identity.ports.accounts import PermissionStore
from app.use_cases.shared.errors import CustomPermissionError
from app.use_cases.shared.queries.filters import PermissionQuery
from app.use_cases.shared.validation.values import (
    is_valid_object,
    is_valid_uuid,
)


class GrantResourcePermission:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        permission_repository: PermissionStore,
        permission_resources: PermissionResources,
    ) -> None:
        self.identity = identity
        self.permission_repository = permission_repository
        self.permission_resources = permission_resources

    def execute(self, data: PermissionGrant) -> PermissionGrant:
        self.identity.authorization.check_access([AgentType.USER])
        is_valid_uuid(data.agent_uuid, UuidEntity.PERMISSION_AGENT)
        is_valid_uuid(data.resource_uuid, UuidEntity.PERMISSION_RESOURCE)
        if not data.supports_agent():
            msg = f"Agent type {data.agent_type.value} is invalid"
            raise CustomPermissionError(
                msg, code=ErrorCode.PERMISSION_AGENT_TYPE_INVALID
            )
        self.permission_resources.validate_resource_type(data.resource_type)
        resource = self.permission_repository.get_resource(data)
        is_valid_object(resource, NotFoundEntity(data.resource_type))
        self.identity.authorization.check_ownership(
            resource, [OwnershipType.CREATOR]
        )
        agent = self.permission_repository.get_agent(data)
        is_valid_object(agent, NotFoundEntity(data.agent_type))
        if (
            ResourceAccess.owner_uuid(resource, AgentType(data.agent_type))
            == agent.uuid
        ):
            msg = "Permission already exists through ownership"
            raise CustomPermissionError(msg, code=ErrorCode.PERMISSION_EXISTS)
        return self.permission_repository.create(data)


class ListResourcePermissions:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        permission_repository: PermissionStore,
        permission_resources: PermissionResources,
    ) -> None:
        self.identity = identity
        self.permission_repository = permission_repository
        self.permission_resources = permission_resources

    def execute(
        self, filters: PermissionQuery
    ) -> tuple[int, list[PermissionGrant]]:
        self.identity.authorization.check_access([AgentType.USER])
        is_valid_uuid(filters.resource_uuid, UuidEntity.PERMISSION_RESOURCE)
        self.permission_resources.validate_resource_type(filters.resource_type)
        resource = self.permission_repository.get_resource(
            PermissionGrant(
                resource_uuid=filters.resource_uuid,
                resource_type=filters.resource_type,
            )
        )
        is_valid_object(resource, NotFoundEntity(filters.resource_type))
        self.identity.authorization.check_ownership(
            resource, [OwnershipType.CREATOR]
        )
        return self.permission_repository.get_resource_agents(filters)


class RevokeResourcePermission:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        permission_repository: PermissionStore,
    ) -> None:
        self.identity = identity
        self.permission_repository = permission_repository

    def execute(
        self, agent_uuid: uuid_pkg.UUID, resource_uuid: uuid_pkg.UUID
    ) -> None:
        self.identity.authorization.check_access([AgentType.USER])
        permission = self.permission_repository.get_for_pair(
            agent_uuid, resource_uuid
        )
        is_valid_object(permission, NotFoundEntity.PERMISSION)
        if permission.agent_user_uuid != self.identity.current_agent.uuid:
            resource = self.permission_repository.get_resource(
                permission.to_grant()
            )
            self.identity.authorization.check_ownership(
                resource, [OwnershipType.CREATOR]
            )
        self.permission_repository.delete(permission.uuid)
