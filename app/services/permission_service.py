import uuid as uuid_pkg

from fastapi import Depends

from app.configs.error_codes import ErrorCode
from app.configs.errors import CustomPermissionError
from app.domain.permission_model import PermissionBaseType
from app.dto.enum import (
    AgentType,
    NotFoundEntity,
    OwnershipType,
    UuidEntity,
)
from app.repositories.permission_repository import PermissionRepository
from app.schemas.pydantic.permission import PermissionCreate, PermissionFilter
from app.services.access_service import AccessService
from app.services.validators import is_valid_object, is_valid_uuid


class PermissionService:
    def __init__(
        self,
        access_service: AccessService = Depends(),
        permission_repository: PermissionRepository = Depends(),
    ) -> None:
        self.access_service = access_service
        self.permission_repository = permission_repository

    def create(self, data: PermissionCreate) -> PermissionBaseType:
        self.access_service.authorization.check_access([AgentType.USER])
        is_valid_uuid(data.agent_uuid, UuidEntity.PERMISSION_AGENT)
        is_valid_uuid(data.resource_uuid, UuidEntity.PERMISSION_RESOURCE)
        self.permission_repository.is_valid_agent_type(data.agent_type)
        self.permission_repository.is_valid_resource_type(data.resource_type)

        permission = PermissionBaseType(**data.model_dump())
        resource = self.permission_repository.get_resource(permission)
        is_valid_object(resource, NotFoundEntity(data.resource_type))
        self.access_service.authorization.check_ownership(
            resource, [OwnershipType.CREATOR]
        )

        agent = self.permission_repository.get_agent(permission)
        is_valid_object(agent, NotFoundEntity(data.agent_type))
        if (
            self.permission_repository.owner_uuid(resource, data.agent_type)
            == agent.uuid
        ):
            msg = "Permission already exists through ownership"
            raise CustomPermissionError(msg, code=ErrorCode.PERMISSION_EXISTS)

        return self.permission_repository.create(permission)

    def get_resource_agents(
        self, filters: PermissionFilter
    ) -> tuple[int, list[PermissionBaseType]]:
        self.access_service.authorization.check_access([AgentType.USER])
        is_valid_uuid(filters.resource_uuid, UuidEntity.PERMISSION_RESOURCE)
        self.permission_repository.is_valid_resource_type(
            filters.resource_type
        )

        resource = self.permission_repository.get_resource(
            PermissionBaseType(
                resource_uuid=filters.resource_uuid,
                resource_type=filters.resource_type,
            )
        )
        is_valid_object(resource, NotFoundEntity(filters.resource_type))
        self.access_service.authorization.check_ownership(
            resource, [OwnershipType.CREATOR]
        )
        return self.permission_repository.get_resource_agents(filters)

    def delete(
        self, agent_uuid: uuid_pkg.UUID, resource_uuid: uuid_pkg.UUID
    ) -> None:
        self.access_service.authorization.check_access([AgentType.USER])
        permission = self.permission_repository.get_for_pair(
            agent_uuid, resource_uuid
        )
        is_valid_object(permission, NotFoundEntity.PERMISSION)

        if (
            permission.agent_user_uuid
            != self.access_service.current_agent.uuid
        ):
            resource = self.permission_repository.get_resource(
                self.permission_repository.domain_to_base_type(permission)
            )
            self.access_service.authorization.check_ownership(
                resource, [OwnershipType.CREATOR]
            )

        self.permission_repository.delete(permission)
