import uuid as uuid_pkg

from fastapi import APIRouter, Depends, status

from app.entities.identity.permission import PermissionGrant
from app.interface_adapters.inbound.http.dependencies import (
    HttpUseCase,
    instance_configuration,
)
from app.interface_adapters.inbound.http.schemas.identity.permission import (
    PermissionCreate,
    PermissionFilter,
    PermissionRead,
    PermissionsRead,
)
from app.use_cases.identity.permissions.grants import (
    GrantResourcePermission,
    ListResourcePermissions,
    RevokeResourcePermission,
)
from app.use_cases.shared.ports.configuration import InstanceConfiguration

router = APIRouter()


@router.post(
    "", response_model=PermissionRead, status_code=status.HTTP_201_CREATED
)
def create(
    data: PermissionCreate,
    grant_resource_permission: GrantResourcePermission = Depends(
        HttpUseCase(GrantResourcePermission)
    ),
):
    return PermissionRead.model_validate(
        grant_resource_permission.execute(
            PermissionGrant(**data.model_dump())
        ),
        from_attributes=True,
    )


@router.get("/get_resource_agents", response_model=PermissionsRead)
def get_resource_agents(
    filters: PermissionFilter = Depends(PermissionFilter),
    list_resource_permissions: ListResourcePermissions = Depends(
        HttpUseCase(ListResourcePermissions)
    ),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    count, permissions = list_resource_permissions.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )
    return PermissionsRead(
        count=count,
        permissions=[
            PermissionRead.model_validate(item, from_attributes=True)
            for item in permissions
        ],
    )


@router.delete("/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def delete(
    agent_uuid: uuid_pkg.UUID,
    resource_uuid: uuid_pkg.UUID,
    revoke_resource_permission: RevokeResourcePermission = Depends(
        HttpUseCase(RevokeResourcePermission)
    ),
):
    return revoke_resource_permission.execute(
        agent_uuid=agent_uuid, resource_uuid=resource_uuid
    )
