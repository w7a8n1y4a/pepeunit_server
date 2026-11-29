import uuid as uuid_pkg
from dataclasses import dataclass

from pydantic import BaseModel

from app.entities.identity.enums import PermissionEntities
from app.interface_adapters.inbound.http.schemas.common.pagination import (
    BasePaginationRestMixin,
)
from app.use_cases.shared.queries.filters import PermissionQuery


class PermissionRead(BaseModel):
    uuid: uuid_pkg.UUID

    agent_uuid: uuid_pkg.UUID
    agent_type: PermissionEntities

    resource_uuid: uuid_pkg.UUID
    resource_type: PermissionEntities


class PermissionCreate(BaseModel):
    agent_uuid: uuid_pkg.UUID
    agent_type: PermissionEntities

    resource_uuid: uuid_pkg.UUID
    resource_type: PermissionEntities


@dataclass
class PermissionFilter(BasePaginationRestMixin[PermissionQuery]):
    QUERY_TYPE = PermissionQuery

    resource_uuid: uuid_pkg.UUID
    resource_type: PermissionEntities
    agent_type: PermissionEntities | None = None


class PermissionsRead(BaseModel):
    count: int
    permissions: list[PermissionRead]
