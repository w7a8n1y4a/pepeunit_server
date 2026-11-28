import uuid as uuid_pkg

import pytest

from app.configs.error_codes import ErrorCode
from app.configs.errors import (
    CustomPermissionError,
    NoAccessError,
    ValidationError,
)
from app.dto.enum import PermissionEntities
from app.schemas.pydantic.permission import PermissionCreate, PermissionFilter
from app.schemas.pydantic.unit import UnitFilter
from app.schemas.pydantic.unit_io import UnitIOFilter
from tests.integration.helpers.http import api_request
from tests.integration.helpers.services import (
    permission_service,
    unit_io_service,
    unit_service,
)


def test_create_permission(
    crud_unit, admin_user, regular_user_token, database
) -> None:
    service = permission_service(database, regular_user_token)
    new_permission = service.create(
        PermissionCreate(
            agent_uuid=admin_user.uuid,
            agent_type=PermissionEntities.USER,
            resource_uuid=crud_unit.uuid,
            resource_type=PermissionEntities.UNIT,
        )
    )
    assert new_permission.resource_uuid == crud_unit.uuid


def test_create_permission_invalid_agent(
    crud_unit, admin_user, regular_user_token, database
) -> None:
    service = permission_service(database, regular_user_token)
    with pytest.raises(ValidationError):
        service.create(
            PermissionCreate(
                agent_uuid=admin_user.uuid,
                agent_type=PermissionEntities.UNIT,
                resource_uuid=crud_unit.uuid,
                resource_type=PermissionEntities.UNIT,
            )
        )


def test_create_permission_invalid_resource(
    crud_unit, admin_user, regular_user_token, database
) -> None:
    service = permission_service(database, regular_user_token)
    with pytest.raises(ValidationError):
        service.create(
            PermissionCreate(
                agent_uuid=admin_user.uuid,
                agent_type=PermissionEntities.USER,
                resource_uuid=crud_unit.uuid,
                resource_type=PermissionEntities.UNIT_IO,
            )
        )


def test_get_permission(
    private_crud_unit, regular_user_token, database
) -> None:
    service = permission_service(database, regular_user_token)
    count, target_agents = service.get_resource_agents(
        PermissionFilter.unlimited(
            resource_uuid=private_crud_unit.uuid,
            resource_type=PermissionEntities.UNIT,
        )
    )
    assert count == 0
    assert target_agents == []

    with pytest.raises(CustomPermissionError):
        service.get_resource_agents(
            PermissionFilter(
                resource_uuid=private_crud_unit.uuid,
                resource_type=PermissionEntities.USER,
            )
        )


def test_delete_permission(
    crud_unit, admin_user, regular_user_token, database
) -> None:
    service = permission_service(database, regular_user_token)
    service.create(
        PermissionCreate(
            agent_uuid=admin_user.uuid,
            agent_type=PermissionEntities.USER,
            resource_uuid=crud_unit.uuid,
            resource_type=PermissionEntities.UNIT,
        )
    )
    service.delete(admin_user.uuid, crud_unit.uuid)

    with pytest.raises(ValidationError):
        service.delete(uuid_pkg.uuid4(), uuid_pkg.uuid4())


def test_visibility_get_matrix(
    live_units,
    extra_user_token,
    database,
    cc,
) -> None:
    extra_units = unit_service(database, cc, extra_user_token)
    extra_units.get(live_units.universal_manual_unit.uuid)
    extra_units.get(live_units.n_records_unit.uuid)
    with pytest.raises(NoAccessError):
        extra_units.get(live_units.universal_auto_unit.uuid)


def test_visibility_list_hides_private(
    live_units, extra_user_token, database, cc
) -> None:
    extra_units = unit_service(database, cc, extra_user_token)
    _, units = extra_units.list(
        UnitFilter(uuids=[live_units.universal_auto_unit.uuid])
    )
    assert all(
        unit[0].uuid != live_units.universal_auto_unit.uuid for unit in units
    )


def test_bot_sees_only_public(live_units, database, cc) -> None:
    bot_units = unit_service(database, cc, None)
    bot_units.get(live_units.universal_manual_unit.uuid)
    with pytest.raises(NoAccessError):
        bot_units.get(live_units.n_records_unit.uuid)
    with pytest.raises(NoAccessError):
        bot_units.get(live_units.universal_auto_unit.uuid)


def test_permission_grants_and_revokes_private_access(
    private_crud_unit,
    extra_user,
    extra_user_token,
    regular_user_token,
    database,
    cc,
) -> None:
    extra_units = unit_service(database, cc, extra_user_token)
    with pytest.raises(NoAccessError):
        extra_units.get(private_crud_unit.uuid)

    permissions = permission_service(database, regular_user_token)
    permissions.create(
        PermissionCreate(
            agent_uuid=extra_user.uuid,
            agent_type=PermissionEntities.USER,
            resource_uuid=private_crud_unit.uuid,
            resource_type=PermissionEntities.UNIT,
        )
    )
    assert (
        extra_units.get(private_crud_unit.uuid).uuid == private_crud_unit.uuid
    )
    _, units = extra_units.list(UnitFilter(uuids=[private_crud_unit.uuid]))
    assert any(unit[0].uuid == private_crud_unit.uuid for unit in units)
    count, units = extra_units.list(
        UnitFilter(uuids=[private_crud_unit.uuid]),
        is_include_output_unit_ios=True,
    )
    assert count == 0
    assert units == []

    permission_service(database, extra_user_token).delete(
        extra_user.uuid, private_crud_unit.uuid
    )
    with pytest.raises(NoAccessError):
        extra_units.get(private_crud_unit.uuid)


def test_create_permission_duplicate(
    private_crud_unit, extra_user, regular_user_token, database
) -> None:
    service = permission_service(database, regular_user_token)
    payload = PermissionCreate(
        agent_uuid=extra_user.uuid,
        agent_type=PermissionEntities.USER,
        resource_uuid=private_crud_unit.uuid,
        resource_type=PermissionEntities.UNIT,
    )
    service.create(payload)
    with pytest.raises(CustomPermissionError):
        service.create(payload)


def test_private_access_is_implicit_for_owner_and_unit(
    private_crud_unit, regular_user_token, database, cc
) -> None:
    owner_units = unit_service(database, cc, regular_user_token)
    unit_token = owner_units.generate_token(private_crud_unit.uuid)
    unit = unit_service(database, cc, unit_token)

    assert (
        owner_units.get(private_crud_unit.uuid).uuid == private_crud_unit.uuid
    )
    assert unit.get(private_crud_unit.uuid).uuid == private_crud_unit.uuid
    count, _ = unit.list(UnitFilter(uuids=[private_crud_unit.uuid]))
    assert count == 1

    unit_ios = unit_io_service(database, cc, unit_token)
    _, nodes = unit_ios.list(
        UnitIOFilter.unlimited(unit_uuid=private_crud_unit.uuid)
    )
    assert nodes
    assert unit_ios.get(nodes[0].uuid).uuid == nodes[0].uuid
    count, rows = permission_service(
        database, regular_user_token
    ).get_resource_agents(
        PermissionFilter.unlimited(
            resource_uuid=nodes[0].uuid,
            resource_type=PermissionEntities.UNIT_IO,
        )
    )
    assert count == 0
    assert rows == []


def test_only_owner_manages_foreign_permission_over_rest(
    private_crud_unit,
    admin_user,
    extra_user_token,
    regular_user_token,
) -> None:
    grant = PermissionCreate(
        agent_uuid=admin_user.uuid,
        agent_type=PermissionEntities.USER,
        resource_uuid=private_crud_unit.uuid,
        resource_type=PermissionEntities.UNIT,
    )
    payload = grant.model_dump(mode="json")
    response = api_request(
        "POST", "/permission", extra_user_token, json=payload
    )
    assert response.status_code == 403
    assert response.json()["error_code"] == ErrorCode.ACCESS_NOT_CREATOR

    response = api_request(
        "POST", "/permission", regular_user_token, json=payload
    )
    assert response.status_code == 201
    permission_uuid = response.json()["uuid"]
    response = api_request(
        "GET",
        "/permission/get_resource_agents",
        extra_user_token,
        params={
            "resource_uuid": str(grant.resource_uuid),
            "resource_type": grant.resource_type.value,
        },
    )
    assert response.status_code == 403

    query = {
        "agent_uuid": str(grant.agent_uuid),
        "resource_uuid": str(grant.resource_uuid),
    }
    response = api_request(
        "DELETE",
        f"/permission/{permission_uuid}",
        extra_user_token,
        params=query,
    )
    assert response.status_code == 403
    response = api_request(
        "DELETE",
        f"/permission/{permission_uuid}",
        regular_user_token,
        params=query,
    )
    assert response.status_code == 204
