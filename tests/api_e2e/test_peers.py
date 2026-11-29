import uuid as uuid_pkg
from http import HTTPStatus

import pytest

from tests.api_e2e.client import Account, Api, Identity
from tests.api_e2e.contract import Error
from tests.api_e2e.resources import Resources


class PeerPages:
    @staticmethod
    def collect(api: Api, path: str, field: str, **query) -> list:
        limit = api.instance["settings"]["pu_instance_max_pagination_size"]
        result = []
        offset = 0
        while True:
            page = api.call(
                "GET", path, params={**query, "offset": offset, "limit": limit}
            ).json()
            result.extend(page[field])
            offset += limit
            if offset >= page["total_count"]:
                return result

    @classmethod
    def find(cls, api: Api, uuid: str) -> dict | None:
        return next(
            (
                peer
                for peer in cls.collect(api, "/peers", "peers")
                if peer["uuid"] == uuid
            ),
            None,
        )


def test_federation_public_pages(api: Api) -> None:
    for path, key in (
        ("/peers", "peers"),
        ("/peers/urls", "urls"),
        ("/peers/repos", "repos"),
    ):
        page = api.call("GET", path, params={"limit": 1}).json()
        assert 0 <= len(page[key]) <= min(page["total_count"], 1)
        empty = api.call("GET", path, params={"limit": 0}).json()
        assert empty[key] == []


def test_owner_clears_only_the_selected_api_e2e_run(
    api: Api, user: Account, admin: Identity, owner: str
) -> None:
    other_run = Api(api.client, api.config)
    with other_run.temporary_account("cleanup") as account:
        try:
            peer = api.call(
                "POST",
                "/peers",
                admin.token,
                json={"url": other_run.unreachable_peer_url("crud")},
                status=HTTPStatus.CREATED,
            ).json()
            for token, error in (
                (None, Error.ACCESS_AGENT_TYPE_NOT_ALLOWED),
                (user.token, Error.ACCESS_ROLE_NOT_ALLOWED),
                (admin.token, Error.ACCESS_ROLE_NOT_ALLOWED),
            ):
                api.call(
                    "DELETE",
                    "/instances/api_e2e_data",
                    token,
                    params={"run_id": other_run.run_id},
                    status=HTTPStatus.FORBIDDEN,
                    code=error,
                )
            api.call("GET", f"/users/{account.uuid}", user.token)
            assert PeerPages.find(api, peer["uuid"])
            api.clear_test_data(owner, run_id=other_run.run_id)
            api.call(
                "GET",
                f"/users/{account.uuid}",
                user.token,
                status=HTTPStatus.UNPROCESSABLE_CONTENT,
                code=Error.USER_NOT_FOUND,
            )
            api.call("GET", f"/users/{user.uuid}", user.token)
            assert PeerPages.find(api, peer["uuid"]) is None
        finally:
            api.clear_test_data(owner, run_id=other_run.run_id)


def test_federation_admin_mutations(
    api: Api, user: Account, admin: Identity, resources: Resources
) -> None:
    url = api.unreachable_peer_url("crud")
    payload = {"url": url}
    for token in (None, user.token):
        api.call(
            "POST", "/peers", token, json=payload, status=HTTPStatus.FORBIDDEN
        )
    api.call(
        "POST",
        "/peers",
        admin.token,
        json={"url": "https://example.invalid/not-current"},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.PEER_URL_ENDPOINT,
    )
    peer = resources.create("/peers", admin.token, payload)
    path = f"/peers/{peer['uuid']}"
    assert peer["trust_status"] == "Trust"
    api.call(
        "POST",
        "/peers",
        admin.token,
        json=payload,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.PEER_URL_EXISTS,
    )
    page = api.wait(
        lambda: PeerPages.find(api, peer["uuid"]),
        bool,
        "peer not visible on the public API",
        timeout=70,
    )
    assert page["url"] == url
    assert url in PeerPages.collect(api, "/peers/urls", "urls")
    repos_page = api.call("GET", "/peers/repos", params={"limit": 1}).json()
    assert 0 <= len(repos_page["repos"]) <= min(repos_page["total_count"], 1)
    for token in (None, user.token):
        api.call(
            "PATCH",
            path,
            token,
            json={"trust_status": "Blocking"},
            status=HTTPStatus.FORBIDDEN,
        )
        api.call("DELETE", path, token, status=HTTPStatus.FORBIDDEN)
    api.call(
        "PATCH",
        path,
        admin.token,
        json={"trust_status": "Pending"},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.PEER_TRUST_STATUS_INVALID,
    )
    block = api.call(
        "PATCH", path, admin.token, json={"trust_status": "Blocking"}
    ).json()
    assert block["trust_status"] == "Blocking"
    assert (
        block["last_collection_status"] == "Blocking"
        and block["last_ping"] is None
    )
    resources.remove(path)
    api.wait(
        lambda: PeerPages.find(api, peer["uuid"]),
        lambda result: result is None,
        "deleted peer still appears on the public API",
        timeout=70,
    )


def test_peer_scan_authorization_and_feature_flag(
    api: Api, user: Account, admin: Identity
) -> None:
    for endpoint in (f"/peers/scan/{uuid_pkg.uuid4()}",):
        api.call(
            "POST",
            endpoint,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
        )
        api.call(
            "POST",
            endpoint,
            user.token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_ROLE_NOT_ALLOWED,
        )
        if not api.instance["feature_flags"]["pu_ff_federation_enable"]:
            api.call(
                "POST",
                endpoint,
                admin.token,
                status=HTTPStatus.METHOD_NOT_ALLOWED,
                code=Error.FEATURE_DISABLED,
            )


@pytest.mark.federation
def test_scan_unreachable_peer_records_error(
    api: Api, admin: Identity, resources: Resources
) -> None:
    peer = resources.create(
        "/peers",
        admin.token,
        {"url": api.unreachable_peer_url("scan")},
    )
    uuid = peer["uuid"]
    api.call(
        "POST",
        f"/peers/scan/{uuid}",
        admin.token,
        status=HTTPStatus.NO_CONTENT,
    )
    result = api.wait(
        lambda: PeerPages.find(api, uuid),
        lambda row: (
            row and row["last_collection_status"] in {"Error", "Timeout"}
        ),
        "unreachable peer scan did not update the public cache",
        timeout=95,
    )
    assert result["last_collection_error"] and result["last_ping"] is None


@pytest.mark.federation
def test_scan_live_peer_collects_state(
    api: Api,
    admin: Identity,
    resources: Resources,
    pytestconfig: pytest.Config,
) -> None:
    peer_url = pytestconfig.getoption("--peer-url")
    if not peer_url:
        pytest.skip("provide --peer-url for a live peer scan")
    if peer_url in PeerPages.collect(api, "/peers/urls", "urls"):
        pytest.skip("the configured peer is already registered")
    peer = resources.create("/peers", admin.token, {"url": peer_url})
    uuid = peer["uuid"]
    api.call(
        "POST",
        f"/peers/scan/{uuid}",
        admin.token,
        status=HTTPStatus.NO_CONTENT,
    )
    result = api.wait(
        lambda: PeerPages.find(api, uuid),
        lambda row: row and row["last_collection_status"] == "Success",
        "online peer state did not arrive",
        timeout=95,
    )
    assert result["last_ping"] >= 0
    assert result["consecutive_success_count"] >= 1
    assert result["state"]["state"]["instance_datetime"]
