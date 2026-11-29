import uuid as uuid_pkg
from http import HTTPStatus
from urllib.parse import parse_qs, urlsplit

import pytest
from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

from tests.api_e2e.client import Account, Api, Identity, UserKey
from tests.api_e2e.contract import Error
from tests.api_e2e.images import IconImage


def test_registration_and_paginated_user_search(
    api: Api, user: Account, other: Account
) -> None:
    for token in (user.token, other.token):
        row = api.call("GET", f"/users/{user.uuid}", token).json()
        assert row["login"] == user.login and row["role"] == "User"
    params = {"uuids": [user.uuid, other.uuid], "limit": 1}
    pages = [
        api.call(
            "GET", "/users", user.token, params={**params, "offset": i}
        ).json()
        for i in range(3)
    ]
    assert [page["count"] for page in pages] == [2, 2, 2]
    assert {page["users"][0]["uuid"] for page in pages[:2]} == {
        user.uuid,
        other.uuid,
    }
    assert pages[2]["users"] == []
    result = api.call(
        "GET", "/users", user.token, params={"search_string": user.login}
    ).json()
    assert [item["uuid"] for item in result["users"]] == [user.uuid]
    for path in ("/users", f"/users/{user.uuid}"):
        api.call(
            "GET",
            path,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
        )


def test_registration_rejects_duplicate_and_malformed_keys(
    api: Api, user: Account
) -> None:
    for public_key, error in (
        (user.key.public_key, Error.USER_PUBLIC_KEY_NOT_UNIQUE),
        ("invalid key", Error.USER_PUBLIC_KEY_INVALID),
    ):
        api.call(
            "POST",
            "/users",
            json={"public_key": public_key},
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=error,
        )
    api.call(
        "POST",
        "/users",
        user.token,
        json={"public_key": user.key.public_key},
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
    )


@pytest.mark.parametrize("login", ["a", "invalid login", "a" * 21])
def test_invalid_login_keeps_profile(
    api: Api, user: Account, login: str
) -> None:
    api.call(
        "PATCH",
        f"/users/{user.uuid}",
        user.token,
        json={"login": login},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.USER_LOGIN_INVALID,
    )
    assert (
        api.call("GET", f"/users/{user.uuid}", user.token).json()["login"]
        == user.login
    )


def test_display_names_are_not_unique(
    api: Api, user: Account, other: Account
) -> None:
    path = f"/users/{other.uuid}"
    try:
        row = api.call(
            "PATCH", path, other.token, json={"login": user.login}
        ).json()
        assert row["uuid"] == other.uuid and row["login"] == user.login
    finally:
        api.call("PATCH", path, other.token, json={"login": other.login})


def test_authentication_rejects_invalid_signature_and_replay(
    api: Api, user: Account
) -> None:
    challenge = api.challenge(user.key)
    wrong_key = UserKey(MLDSA87PrivateKey.generate())
    api.call(
        "POST",
        "/users/auth",
        json=wrong_key.auth_body(challenge),
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_SIGNATURE_MISMATCH,
    )
    body = user.key.auth_body(challenge)
    token = api.call("POST", "/users/auth", json=body).json()["token"]
    assert (
        api.call("GET", f"/users/{user.uuid}", token).json()["uuid"]
        == user.uuid
    )
    api.call(
        "POST",
        "/users/auth",
        json=body,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_CHALLENGE_USED_OR_EXPIRED,
    )


@pytest.mark.parametrize(
    ("digest", "error"),
    [
        ("bad digest", Error.USER_PUBLIC_KEY_HASH_INVALID),
        ("0" * 64, Error.USER_NOT_FOUND),
    ],
)
def test_challenge_rejects_bad_identity(
    api: Api, digest: str, error: Error
) -> None:
    api.call(
        "POST",
        "/users/auth/challenge",
        json={"hash_public_key": digest},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=error,
    )


def test_invalid_access_token(api: Api) -> None:
    api.call(
        "GET",
        "/users",
        "invalid-token",
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_TOKEN_INVALID,
    )


def test_owner_controls_admin_role(
    api: Api, user: Account, admin: Identity, other: Account, owner: str
) -> None:
    grant = f"/users/grant_admin/{other.uuid}"
    revoke = f"/users/revoke_admin/{other.uuid}"
    for token in (user.token, admin.token):
        for path in (grant, revoke):
            api.call(
                "PATCH",
                path,
                token,
                status=HTTPStatus.FORBIDDEN,
                code=Error.ACCESS_ROLE_NOT_ALLOWED,
            )
    try:
        assert api.call("PATCH", grant, owner).json()["role"] == "Admin"
        api.call(
            "PATCH",
            f"/users/block/{uuid_pkg.uuid4()}",
            other.token,
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=Error.USER_NOT_FOUND,
        )
    finally:
        assert api.call("PATCH", revoke, owner).json()["role"] == "User"
    api.call(
        "PATCH",
        f"/users/block/{uuid_pkg.uuid4()}",
        other.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_ROLE_NOT_ALLOWED,
    )


def test_admin_blocks_and_restores_existing_session(
    api: Api, user: Account, admin: Identity, other: Account
) -> None:
    block = f"/users/block/{other.uuid}"
    unblock = f"/users/unblock/{other.uuid}"
    for path in (block, unblock):
        api.call(
            "PATCH",
            path,
            user.token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_ROLE_NOT_ALLOWED,
        )
    try:
        api.call("PATCH", block, admin.token, status=HTTPStatus.NO_CONTENT)
        api.call(
            "GET",
            "/users",
            other.token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_AGENT_BLOCKED_OR_NOT_FOUND,
        )
        assert (
            api.call("GET", f"/users/{other.uuid}", user.token).json()[
                "status"
            ]
            == "Blocked"
        )
    finally:
        api.call("PATCH", unblock, admin.token, status=HTTPStatus.NO_CONTENT)
    assert (
        api.call("GET", f"/users/{other.uuid}", other.token).json()["status"]
        == "Active"
    )


def test_verification_link_follows_telegram_flag(
    api: Api, user: Account
) -> None:
    path = "/users/generate_verification_link/"
    if not api.instance["feature_flags"]["pu_ff_telegram_bot_enable"]:
        api.call(
            "GET",
            path,
            user.token,
            status=HTTPStatus.METHOD_NOT_ALLOWED,
            code=Error.FEATURE_DISABLED,
        )
        return
    api.call(
        "GET",
        path,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
    )
    first = api.call("GET", path, user.token).json()
    second = api.call("GET", path, user.token).json()
    assert first.startswith(api.instance["telegram_bot"])
    assert parse_qs(urlsplit(first).query)["start"][0]
    assert first != second


def test_cleanup_is_backend_only_and_matches_registered_identity(
    api: Api, user: Account, admin: Identity, owner: str
) -> None:
    if not api.config.clear_data_after_run:
        pytest.skip("test account cleanup is disabled for this run")
    with api.temporary_account("cleanup") as disposable:
        account_path = f"/users/{disposable.uuid}"
        path = f"/users/api_e2e/{disposable.uuid}"
        params = {"hash_public_key": disposable.key.hash_public_key}
        for token in (None, user.token, admin.token, owner):
            api.call(
                "DELETE",
                path,
                token,
                params=params,
                status=HTTPStatus.FORBIDDEN,
                code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
            )
        api.call(
            "DELETE",
            path,
            api.config.backend_token,
            params={"hash_public_key": user.key.hash_public_key},
            status=HTTPStatus.NO_CONTENT,
        )
        account = api.call("GET", account_path, user.token).json()
        api.call(
            "PATCH",
            account_path,
            disposable.token,
            json={
                "login": disposable.login.removeprefix(Api.TEST_NAME_PREFIX)
            },
        )
        try:
            api.remove_user(disposable.uuid, disposable.key)
            api.call("GET", account_path, user.token)
        finally:
            api.call(
                "PATCH",
                account_path,
                disposable.token,
                json={"login": disposable.login},
            )
        api.remove_user(disposable.uuid, disposable.key)
        api.call(
            "GET",
            account_path,
            user.token,
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=Error.USER_NOT_FOUND,
        )
        api.call(
            "GET",
            f"/icons/{account['icon_uuid']}",
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=Error.ICON_NOT_FOUND,
        )


def test_icon_content_permissions_and_replacement(
    api: Api, user: Account, other: Account, admin: Identity
) -> None:
    original = api.call("GET", f"/users/{user.uuid}", user.token).json()[
        "icon_uuid"
    ]
    prior = api.call("GET", f"/icons/{original}")
    assert prior.headers["content-type"] == "image/png"
    assert "immutable" in prior.headers["cache-control"]
    assert prior.headers["etag"]

    content = IconImage.png()
    payload = IconImage.upload("User", user.uuid, content)
    for token in (other.token, admin.token):
        api.call(
            "POST",
            "/icons",
            token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_ICON_OWNER_ONLY,
            **payload,
        )
    api.call(
        "POST",
        "/icons",
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
        **payload,
    )
    icon = api.call(
        "POST", "/icons", user.token, status=HTTPStatus.CREATED, **payload
    ).json()
    assert icon["uuid"] != original
    assert api.call("GET", f"/icons/{icon['uuid']}").content == content
    api.call(
        "GET",
        f"/icons/{original}",
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.ICON_NOT_FOUND,
    )

    for invalid, error in (
        (b"not a png", Error.ICON_NOT_PNG),
        (IconImage.png(128), Error.ICON_WRONG_SIZE),
        (content + bytes(128 * 1024), Error.ICON_TOO_LARGE),
    ):
        api.call(
            "POST",
            "/icons",
            user.token,
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=error,
            **IconImage.upload("User", user.uuid, invalid),
        )
    profile = api.call("GET", f"/users/{user.uuid}", user.token).json()
    assert profile["icon_uuid"] == icon["uuid"]
