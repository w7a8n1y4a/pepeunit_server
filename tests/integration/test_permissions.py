import pytest

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.identity.enums import PermissionEntities
from app.entities.identity.permission import PermissionGrant
from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.devices.units.management import ListUnits
from app.use_cases.identity.permissions.grants import GrantResourcePermission
from app.use_cases.shared.errors import ValidationError
from app.use_cases.shared.queries.filters import UnitQuery
from tests.integration.conftest import IsolatedData


def test_unit_and_output_grants_filter_rows_before_paginating(
    data: IsolatedData,
) -> None:
    creator, viewer = data.user(), data.user()
    repo = data.repository(creator)
    private = data.unit(creator, repo, "a-private")
    public = data.unit(
        creator, repo, "b-public", visibility=VisibilityLevel.PUBLIC
    )
    hidden = data.unit(creator, repo, "c-hidden")
    private_output = data.output(private, "sensor")
    data.output(public, "sensor")
    data.output(hidden, "sensor")
    with data.composition.open(data.token(creator)) as scope:
        scope.resolve(GrantResourcePermission).execute(
            PermissionGrant(
                agent_uuid=viewer.uuid,
                agent_type=PermissionEntities.USER,
                resource_uuid=private.uuid,
                resource_type=PermissionEntities.UNIT,
            )
        )
    query = UnitQuery(
        uuids=[private.uuid, public.uuid, hidden.uuid],
        unit_io_type=[UnitIOTypeEnum.OUTPUT],
        limit=1,
        order_by_create_date=None,
        order_by_last_update=None,
    )
    with data.composition.open(data.token(viewer)) as scope:
        units = scope.resolve(ListUnits)
        count, page = units.execute(query)
        assert count == 2
        assert [unit.uuid for unit, _ in page] == [private.uuid]
        count, page = units.execute(query, is_include_output_unit_ios=True)
        assert count == 1
        assert [unit.uuid for unit, _ in page] == [public.uuid]
        only_private = UnitQuery(uuids=[private.uuid])
        assert units.execute(
            only_private, is_include_output_unit_ios=True
        ) == (0, [])

    with data.composition.open(data.token(creator)) as scope:
        scope.resolve(GrantResourcePermission).execute(
            PermissionGrant(
                agent_uuid=viewer.uuid,
                agent_type=PermissionEntities.USER,
                resource_uuid=private_output.uuid,
                resource_type=PermissionEntities.UNIT_IO,
            )
        )
    with data.composition.open(data.token(viewer)) as scope:
        units = scope.resolve(ListUnits)
        count, page = units.execute(query, is_include_output_unit_ios=True)
        assert count == 2
        assert [
            (unit.uuid, [node.uuid for node in ios]) for unit, ios in page
        ] == [(private.uuid, [private_output.uuid])]
        query.offset = 2
        assert units.execute(query, is_include_output_unit_ios=True) == (2, [])


@pytest.mark.parametrize(
    ("agent_type", "resource_type", "error_code"),
    [
        (
            PermissionEntities.UNIT,
            PermissionEntities.UNIT,
            ErrorCode.UNIT_NOT_FOUND,
        ),
        (
            PermissionEntities.USER,
            PermissionEntities.UNIT_IO,
            ErrorCode.UNIT_IO_NOT_FOUND,
        ),
    ],
)
def test_grants_resolve_agent_and_resource_in_their_own_tables(
    data: IsolatedData,
    agent_type: PermissionEntities,
    resource_type: PermissionEntities,
    error_code: ErrorCode,
) -> None:
    creator, other = data.user(), data.user()
    unit = data.unit(creator, data.repository(creator), "controller")
    with data.composition.open(data.token(creator)) as scope:
        with pytest.raises(ValidationError) as error:
            scope.resolve(GrantResourcePermission).execute(
                PermissionGrant(
                    agent_uuid=other.uuid,
                    agent_type=agent_type,
                    resource_uuid=unit.uuid,
                    resource_type=resource_type,
                )
            )
        assert error.value.error_code == error_code
    with data.composition.open() as scope:
        assert scope.permission_repository.get_all_count() == 0
