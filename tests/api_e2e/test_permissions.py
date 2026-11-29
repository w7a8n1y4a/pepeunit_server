from http import HTTPStatus

import pytest

from tests.api_e2e.client import Account, Api, Identity
from tests.api_e2e.contract import Error
from tests.api_e2e.device import Device


@pytest.mark.parametrize("resource", ["Unit", "UnitIO"])
def test_permissions_grant_visibility_and_can_be_revoked(
    api: Api,
    user: Account,
    other: Account,
    admin: Identity,
    owner: str,
    private_device: Device,
    resource: str,
) -> None:
    if resource == "Unit":
        uuid = private_device.uuid
        endpoint = f"/units/{uuid}"
        listing = "/units"
        field = "units"
    else:
        uuid = private_device.output_uuid(Device.COUNTER_OUTPUT)
        endpoint = f"/unit_ios/{uuid}"
        listing = "/unit_ios"
        field = "unit_ios"
    params = {"resource_uuid": uuid, "resource_type": resource}
    grants = "/permission/get_resource_agents"
    assert (
        api.call("GET", endpoint, private_device.token).json()["uuid"] == uuid
    )
    assert api.call("GET", grants, user.token, params=params).json() == {
        "count": 0,
        "permissions": [],
    }
    payload = params | {"agent_uuid": other.uuid, "agent_type": "User"}
    for token in (other.token, admin.token, owner):
        api.call(
            "GET",
            endpoint,
            token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_PRIVATE_VISIBILITY,
        )
        api.call(
            "POST",
            "/permission",
            token,
            json=payload,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_NOT_CREATOR,
        )
        api.call(
            "GET",
            grants,
            token,
            params=params,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_NOT_CREATOR,
        )
    api.call(
        "POST",
        "/permission",
        user.token,
        json=payload | {"agent_uuid": user.uuid},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.PERMISSION_EXISTS,
    )
    permission = api.call(
        "POST",
        "/permission",
        user.token,
        json=payload,
        status=HTTPStatus.CREATED,
    ).json()
    assert (
        permission["agent_uuid"] == other.uuid
        and permission["resource_uuid"] == uuid
    )
    api.call(
        "POST",
        "/permission",
        user.token,
        json=payload,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.PERMISSION_EXISTS,
    )
    page = api.call(
        "GET", grants, user.token, params=params | {"agent_type": "User"}
    ).json()
    assert page["count"] == 1 and page["permissions"] == [permission]
    assert api.call("GET", endpoint, other.token).json()["uuid"] == uuid
    assert (
        api.call("GET", listing, other.token, params={"uuids": [uuid]}).json()[
            field
        ][0]["uuid"]
        == uuid
    )

    delete = f"/permission/{permission['uuid']}"
    pair = {"agent_uuid": other.uuid, "resource_uuid": uuid}
    api.call(
        "DELETE",
        delete,
        admin.token,
        params=pair,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_NOT_CREATOR,
    )
    api.call(
        "DELETE",
        delete,
        other.token,
        params=pair,
        status=HTTPStatus.NO_CONTENT,
    )
    api.call(
        "GET",
        endpoint,
        other.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_PRIVATE_VISIBILITY,
    )
    assert (
        api.call("GET", listing, other.token, params={"uuids": [uuid]}).json()[
            field
        ]
        == []
    )
    api.call(
        "DELETE",
        delete,
        user.token,
        params=pair,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.PERMISSION_NOT_FOUND,
    )


def test_unit_can_be_granted_a_separate_private_io(
    api: Api, user: Account, device: Device, private_device: Device
) -> None:
    uuid = private_device.input_uuid("bounded_counter")
    path = f"/unit_ios/{uuid}"
    payload = {
        "agent_uuid": device.uuid,
        "agent_type": "Unit",
        "resource_uuid": uuid,
        "resource_type": "UnitIO",
    }
    api.call(
        "GET",
        path,
        device.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_PRIVATE_VISIBILITY,
    )
    permission = api.call(
        "POST",
        "/permission",
        user.token,
        json=payload,
        status=HTTPStatus.CREATED,
    ).json()
    api.call("GET", path, device.token)
    api.call(
        "GET",
        f"/units/{private_device.uuid}",
        device.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_PRIVATE_VISIBILITY,
    )
    api.call(
        "POST",
        f"/unit_ios/check_input_state/{uuid}",
        device.token,
        json={"state": "3"},
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_UNIT_INPUT_DENIED,
    )
    api.call("PATCH", path, user.token, json={"is_rewritable_input": True})
    api.call(
        "POST",
        f"/unit_ios/check_input_state/{uuid}",
        device.token,
        json={"state": "3"},
        status=HTTPStatus.NO_CONTENT,
    )
    api.call(
        "DELETE",
        f"/permission/{permission['uuid']}",
        user.token,
        params={"agent_uuid": device.uuid, "resource_uuid": uuid},
        status=HTTPStatus.NO_CONTENT,
    )
    api.call(
        "GET",
        path,
        device.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_PRIVATE_VISIBILITY,
    )
