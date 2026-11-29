from http import HTTPStatus
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from tests.api_e2e.client import Account, Api, Identity
from tests.api_e2e.contract import Error
from tests.api_e2e.datapipe import DataPipe
from tests.api_e2e.device import Device
from tests.api_e2e.resources import Resources


@pytest.mark.grafana
def test_grafana_ticket_and_oidc_exchange(api: Api, user: Account) -> None:
    path = "/grafana/login_ticket"
    api.call(
        "POST",
        path,
        json={},
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
    )
    api.call(
        "POST",
        path,
        user.token,
        json={"path": "https://example.invalid/"},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
    )
    issued = api.call(
        "POST",
        path,
        user.token,
        json={"path": "/grafana/dashboards"},
        status=HTTPStatus.CREATED,
    ).json()
    assert issued["expires_in"] > 0
    enter = api.call(
        "GET",
        "/grafana/enter",
        params={"ticket": issued["ticket"]},
        status=HTTPStatus.SEE_OTHER,
    )
    assert enter.headers["cache-control"] == "no-store"
    assert enter.headers["location"].startswith("/grafana/login/generic_oauth")
    cookie = enter.cookies.get("PepeunitGrafana")
    assert cookie
    assert "httponly" in enter.headers["set-cookie"].lower()
    api.call("GET", f"/users/{user.uuid}", cookie)
    api.call(
        "GET",
        "/users",
        cookie,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
    )
    replay = api.call(
        "GET",
        "/grafana/enter",
        params={"ticket": issued["ticket"]},
        status=HTTPStatus.SEE_OTHER,
    )
    assert replay.headers["location"] == "/grafana/login"
    assert not replay.cookies

    authorization = {
        "client_id": "grafana",
        "redirect_uri": f"{api.instance['grafana']}login/generic_oauth",
        "scope": "openid profile email",
        "state": api.run_id,
    }
    api.call(
        "GET",
        "/grafana/oidc/authorize",
        params=authorization | {"client_id": "unknown-client"},
        status=HTTPStatus.BAD_REQUEST,
    )
    api.call(
        "GET",
        "/grafana/oidc/authorize",
        params=authorization | {"redirect_uri": api.instance["grafana"]},
        status=HTTPStatus.BAD_REQUEST,
    )
    authorize = api.call(
        "GET",
        "/grafana/oidc/authorize",
        params=authorization,
        status=HTTPStatus.TEMPORARY_REDIRECT,
    )
    redirect = parse_qs(urlsplit(authorize.headers["location"]).query)
    assert redirect["state"] == [api.run_id]
    access = api.call(
        "POST", "/grafana/oidc/token", data={"code": redirect["code"][0]}
    ).json()
    assert access["token_type"] == "Bearer"
    assert access["access_token"] != redirect["code"][0]
    api.call(
        "POST",
        "/grafana/oidc/token",
        data={"code": redirect["code"][0]},
        status=HTTPStatus.BAD_REQUEST,
    )
    headers = {"Authorization": f"Bearer {access['access_token']}"}
    userinfo_url = api.url("/grafana/oidc/userinfo")
    row = api.client.get(userinfo_url, headers=headers)
    api.expect(row, HTTPStatus.OK)
    assert (
        row.json()["sub"] == user.uuid
        and row.json()["organization"] == user.key.hash_public_key
    )
    assert row.json()["name"] == user.login
    api.expect(
        api.client.get(userinfo_url, headers=headers), HTTPStatus.BAD_REQUEST
    )
    api.expect(api.client.get(userinfo_url), HTTPStatus.UNAUTHORIZED)
    api.call(
        "POST",
        "/grafana/oidc/token",
        data={"code": "invalid-code"},
        status=HTTPStatus.BAD_REQUEST,
    )


@pytest.mark.grafana
@pytest.mark.datapipe
def test_dashboard_to_live_grafana_and_datasource(
    api: Api,
    user: Account,
    other: Account,
    admin: Identity,
    resources: Resources,
    device: Device,
) -> None:
    name = api.name("dashboard")
    dashboard = resources.create(
        "/grafana/create_dashboard",
        user.token,
        {"name": name},
        delete_prefix="/grafana/delete_dashboard",
    )
    foreign = resources.create(
        "/grafana/create_dashboard",
        other.token,
        {"name": name},
        delete_prefix="/grafana/delete_dashboard",
    )
    uuid = dashboard["uuid"]
    path = f"/grafana/get_dashboard/{uuid}"
    for token in (other.token, admin.token):
        api.call(
            "GET",
            path,
            token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_NOT_CREATOR,
        )
    for token, row in ((user.token, dashboard), (other.token, foreign)):
        result = api.call(
            "GET",
            "/grafana/get_dashboards",
            token,
            params={"search_string": name},
        ).json()
        assert (
            result["count"] == 1
            and result["dashboards"][0]["uuid"] == row["uuid"]
        )
    api.call(
        "POST",
        "/grafana/create_dashboard",
        user.token,
        json={"name": name},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.GRAFANA_NAME_NOT_UNIQUE,
    )
    sync = "/grafana/sync_dashboard"
    api.call(
        "POST",
        sync,
        user.token,
        params={"uuid": uuid},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.GRAFANA_DASHBOARD_HAS_NO_PANELS,
    )

    body = {
        "dashboard_uuid": uuid,
        "title": api.name("panel"),
        "type": "timeseries",
    }
    panel = resources.create(
        "/grafana/create_dashboard_panel",
        user.token,
        body,
        delete_prefix="/grafana/delete_panel",
    )
    api.call(
        "POST",
        "/grafana/create_dashboard_panel",
        user.token,
        json=body,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.GRAFANA_TITLE_NOT_UNIQUE,
    )
    output = device.output_uuid(Device.COUNTER_OUTPUT)
    pipe = DataPipe(api, output, user.token)
    pipe.activate("aggregation")
    pipe.upload(pipe.csv_data("Aggregation"))
    link = {
        "unit_io_uuid": output,
        "dashboard_panels_uuid": panel["uuid"],
        "is_forced_to_json": False,
        "is_last_data": False,
    }
    api.call(
        "POST",
        "/grafana/link_unit_io_to_panel",
        user.token,
        json=link,
        status=HTTPStatus.CREATED,
    )
    api.call(
        "POST",
        "/grafana/link_unit_io_to_panel",
        user.token,
        json=link,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.GRAFANA_UNIT_IO_NOT_UNIQUE,
    )
    panels_path = f"/grafana/get_dashboard_panels/{uuid}"
    panels = api.call("GET", panels_path, user.token).json()
    assert panels["count"] == 1
    assert (
        panels["panels"][0]["unit_ios_for_panel"][0]["unit_io"]["uuid"]
        == output
    )
    synced = api.call("POST", sync, user.token, params={"uuid": uuid}).json()
    assert synced["sync_status"] == "Success", synced["sync_error"]
    loaded = api.call("GET", path, user.token).json()
    assert loaded["dashboard_url"] and loaded["inc_last_version"] >= 1

    datasource = "/grafana/datasource/"
    query = {"format": "timeseries"}
    api.call(
        "GET",
        datasource,
        user.token,
        params=query,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
    )
    if api.config.grafana_auth:
        row = api.call("GET", f"/users/{user.uuid}", user.token).json()
        grafana_url = api.instance["grafana"].rstrip("/")
        with httpx.Client(auth=api.config.grafana_auth, timeout=15) as grafana:
            stored = grafana.get(
                f"{grafana_url}/api/dashboards/uid/{dashboard['grafana_uuid']}",
                headers={"X-Grafana-Org-Id": row["grafana_org_id"]},
            )
            api.expect(stored, HTTPStatus.OK)
        headers = stored.json()["dashboard"]["panels"][0]["targets"][0][
            "url_options"
        ]["headers"]
        credential = next(
            item["value"] for item in headers if item["key"] == "x-auth-token"
        )
        data = api.call("GET", datasource, credential, params=query).json()
        assert {point["value"] for point in data} == {4, 6}
    else:
        credential = ""

    api.call(
        "DELETE",
        f"/grafana/delete_link/{panel['uuid']}",
        user.token,
        params={"unit_io_uuid": output, "dashboard_panel_uuid": panel["uuid"]},
        status=HTTPStatus.NO_CONTENT,
    )
    assert (
        api.call("GET", panels_path, user.token).json()["panels"][0][
            "unit_ios_for_panel"
        ]
        == []
    )
    if credential:
        api.call(
            "GET",
            datasource,
            credential,
            params=query,
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=Error.PANELS_UNIT_IOS_NOT_FOUND,
        )
    resources.remove(f"/grafana/delete_panel/{panel['uuid']}")
    assert api.call("GET", panels_path, user.token).json()["count"] == 0
    resources.remove(f"/grafana/delete_dashboard/{uuid}")
    api.call(
        "GET",
        path,
        user.token,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.DASHBOARD_NOT_FOUND,
    )
