from http import HTTPStatus

from tests.api_e2e.client import Account, Api, Identity
from tests.api_e2e.contract import Error
from tests.api_e2e.images import IconImage
from tests.api_e2e.resources import Resources


def test_group_lifecycle_membership_and_owner_scoping(
    api: Api,
    user: Account,
    other: Account,
    admin: Identity,
    owner: str,
    resources: Resources,
    unit: dict,
) -> None:
    name = api.name("group")
    group = resources.create("/unit_groups", user.token, {"name": name})
    foreign = resources.create("/unit_groups", other.token, {"name": name})
    path = f"/unit_groups/{group['uuid']}"
    icon = api.call("GET", f"/icons/{group['icon_uuid']}")
    assert icon.headers["content-type"] == "image/png"
    assert (
        api.call("GET", path, user.token).json()["creator_uuid"] == user.uuid
    )
    for token in (other.token, admin.token, owner):
        api.call(
            "GET",
            path,
            token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_NOT_CREATOR,
        )
        api.call(
            "DELETE",
            path,
            token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_NOT_CREATOR,
        )
    for token, row in ((user.token, group), (other.token, foreign)):
        assert api.call(
            "GET", "/unit_groups", token, params={"search_string": name}
        ).json() == {
            "count": 1,
            "unit_groups": [row],
        }
    for invalid, error in (
        (name, Error.UNIT_GROUP_NAME_NOT_UNIQUE),
        ("bad name", Error.UNIT_GROUP_NAME_INVALID),
    ):
        api.call(
            "POST",
            "/unit_groups",
            user.token,
            json={"name": invalid},
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=error,
        )

    member = f"{path}/units/{unit['uuid']}"
    for token in (other.token, admin.token):
        api.call(
            "POST",
            member,
            token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_NOT_CREATOR,
        )
    api.call("POST", member, user.token, status=HTTPStatus.NO_CONTENT)
    api.call(
        "POST",
        member,
        user.token,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.UNIT_GROUP_UNIT_ALREADY_IN_GROUP,
    )
    page = api.call(
        "GET",
        path + "/units",
        user.token,
        params={"search_string": unit["name"], "limit": 1},
    ).json()
    assert page["count"] == 1 and page["units"][0]["uuid"] == unit["uuid"]
    assert api.call(
        "GET", path + "/units", user.token, params={"offset": 1, "limit": 1}
    ).json() == {"count": 1, "units": []}
    assert (
        api.call(
            "GET",
            "/unit_groups",
            user.token,
            params={"unit_uuid": unit["uuid"]},
        ).json()["count"]
        == 1
    )
    api.call("DELETE", member, user.token, status=HTTPStatus.NO_CONTENT)
    assert api.call("GET", path + "/units", user.token).json()["units"] == []
    api.call(
        "DELETE",
        member,
        user.token,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.UNIT_GROUP_LINK_NOT_FOUND,
    )

    renamed = api.name("renamed")
    assert (
        api.call("PATCH", path, user.token, json={"name": renamed}).json()[
            "name"
        ]
        == renamed
    )
    replacement = IconImage.png(color="#354abc")
    image = api.call(
        "POST",
        "/icons",
        user.token,
        status=HTTPStatus.CREATED,
        **IconImage.upload("UnitGroup", group["uuid"], replacement),
    ).json()
    assert api.call("GET", f"/icons/{image['uuid']}").content == replacement

    api.call("POST", member, user.token, status=HTTPStatus.NO_CONTENT)
    resources.remove(f"/units/{unit['uuid']}")
    assert api.call("GET", path + "/units", user.token).json()["count"] == 0
    resources.remove(path)
    api.call(
        "GET",
        f"/icons/{image['uuid']}",
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.ICON_NOT_FOUND,
    )
    api.call(
        "GET",
        path,
        user.token,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.UNIT_GROUP_NOT_FOUND,
    )


def test_group_limit_is_enforced_for_the_test_user(
    api: Api, user: Account, owner: str, resources: Resources
) -> None:
    path = "/unit_groups"
    settings = api.call("GET", "/instances/settings", owner).json()
    limit = settings["pu_instance_user_max_group"]
    assert 8 <= limit <= 32
    count = api.call("GET", path, user.token, params={"limit": 0}).json()[
        "count"
    ]
    for _ in range(limit - count):
        resources.create(path, user.token, {"name": api.name("group")})
    api.call(
        "POST",
        path,
        user.token,
        json={"name": api.name("group")},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.UNIT_GROUP_COUNT_LIMIT,
    )
