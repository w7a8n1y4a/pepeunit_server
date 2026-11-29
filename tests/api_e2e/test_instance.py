import uuid as uuid_pkg
from calendar import monthrange
from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from math import isfinite
from urllib.parse import urlsplit

import pytest

from tests.api_e2e.client import Account, Api, Identity
from tests.api_e2e.contract import Error
from tests.api_e2e.device import Device
from tests.api_e2e.images import IconImage


def test_current_instance_and_stable_error_catalog(api: Api) -> None:
    instance = api.instance
    assert instance["schema_version"] == "v1"
    assert instance["name"] and instance["version"]
    assert datetime.fromisoformat(
        instance["state"]["instance_datetime"]
    ).tzinfo
    assert all(
        isinstance(count, int) and count >= 0
        for count in instance["metrics"].values()
    )
    expected = {error.name: error.value for error in Error}
    catalog = api.call("GET", "/error_codes").json()
    assert {key: catalog.get(key) for key in expected} == expected
    assert len(catalog.values()) == len(set(catalog.values()))
    response = api.call("GET", "/openapi.json")
    schema = response.json()
    assert schema["openapi"].startswith("3.")
    for verb, endpoint in sorted(Api.INSTANCE_WIDE_OPERATIONS):
        assert any(
            path.endswith(endpoint) and verb.lower() in methods
            for path, methods in schema["paths"].items()
        ), f"OpenAPI is missing {verb} {endpoint}"
    docs = api.call("GET", api.app_url("/docs"))
    assert docs.headers["content-type"].startswith("text/html")
    assert urlsplit(instance["swagger"]).path in docs.request.url.path


@pytest.mark.prometheus
def test_prometheus_reports_http_traffic(api: Api) -> None:
    api.call("GET", "/instances/current")
    response = api.call("GET", api.app_url("/metrics"))
    assert response.headers["content-type"].startswith("text/plain")
    assert "http_requests_total" in response.text


def test_instance_settings_and_resources_require_owner(
    api: Api, user: Account, admin: Identity, device: Device
) -> None:
    path = "/instances/settings"
    now = datetime.now(UTC)
    history = "/instances/resources"
    params = {
        "start_datetime": (now - timedelta(minutes=5)).isoformat(),
        "end_datetime": now.isoformat(),
    }
    for token in (
        None,
        user.token,
        admin.token,
        device.token,
        api.config.backend_token,
    ):
        api.call("GET", path, token, status=HTTPStatus.FORBIDDEN)
        api.call(
            "GET", history, token, status=HTTPStatus.FORBIDDEN, params=params
        )
        api.call(
            "GET",
            history + "/network_traffic",
            token,
            status=HTTPStatus.FORBIDDEN,
        )


def test_owner_reads_resource_usage(api: Api, owner: str) -> None:
    current = api.call("GET", "/instances/settings", owner).json()
    now = datetime.now(UTC)
    history = "/instances/resources"
    params = {
        "start_datetime": (now - timedelta(minutes=5)).isoformat(),
        "end_datetime": now.isoformat(),
    }
    api.call(
        "GET",
        history,
        owner,
        params=params | {"start_datetime": now.isoformat()},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.INSTANCE_RESOURCE_PERIOD_INVALID,
    )
    too_old = {
        "start_datetime": (now - timedelta(days=122)).isoformat(),
        "end_datetime": (now - timedelta(days=121)).isoformat(),
    }
    assert api.call("GET", history, owner, params=too_old).json() == []
    samples = api.call("GET", history, owner, params=params).json()
    timestamps = [
        datetime.fromisoformat(row["create_datetime"]) for row in samples
    ]
    assert timestamps == sorted(timestamps)
    for row in samples:
        assert all(
            isfinite(row[key]) and row[key] >= 0
            for key in (
                "cpu_percent",
                "ram_percent",
                "network_width_percent",
                "pg_disk_percent",
                "cc_disk_percent",
            )
        )
    before = datetime.now(UTC)
    traffic = api.call("GET", history + "/network_traffic", owner).json()
    start = datetime.fromisoformat(traffic["period_start"])
    end = datetime.fromisoformat(traffic["period_end"])
    assert start <= datetime.now(UTC)
    assert before < end
    reset_day = current["pu_instance_network_traffic_reset_day"]
    for boundary in (start, end):
        assert boundary.hour == boundary.minute == 0
        assert boundary.day == min(
            reset_day, monthrange(boundary.year, boundary.month)[1]
        )
    assert 0 <= traffic["sampled_minutes"] <= traffic["elapsed_minutes"]
    assert (
        traffic["limit_bytes"]
        == current["pu_instance_network_monthly_traffic_limit"]
    )
    assert traffic["limit_percent"] == pytest.approx(
        traffic["estimated_bytes"] * 100 / traffic["limit_bytes"]
    )


def test_backend_run_rejects_unauthorized_agents(
    api: Api, user: Account, device: Device
) -> None:
    path = "/instances/integration_tests"
    for token in (None, device.token, api.config.backend_token):
        if token == "":
            continue
        api.call(
            "POST",
            path,
            token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
        )
    api.call(
        "POST",
        path,
        user.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_ROLE_NOT_ALLOWED,
    )


def test_admin_cannot_start_backend_run(api: Api, admin: Identity) -> None:
    api.call(
        "POST",
        "/instances/integration_tests",
        admin.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_ROLE_NOT_ALLOWED,
    )


def test_instance_settings_update_validates_role_and_values(
    api: Api, user: Account, admin: Identity, owner: str, device: Device
) -> None:
    path = "/instances/settings"
    payload = {"pu_instance_max_pagination_size": 0}
    for token in (
        None,
        user.token,
        admin.token,
        device.token,
        api.config.backend_token,
    ):
        api.call(
            "PATCH", path, token, status=HTTPStatus.FORBIDDEN, json=payload
        )
    for field in (
        "pu_instance_max_pagination_size",
        "pu_instance_user_max_count",
        "pu_instance_user_max_group",
    ):
        api.call(
            "PATCH",
            path,
            owner,
            json={field: 0},
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=Error.INSTANCE_SETTINGS_INVALID,
        )


@pytest.mark.launcher
def test_backend_runs_suite_and_exposes_terminal_result(
    api: Api, owner: str
) -> None:
    path = "/instances/current"
    before = api.call("GET", path).json()["state"]
    notifications_enabled = api.instance["feature_flags"][
        "pu_ff_notification_enable"
    ]

    def notices() -> list[dict]:
        return api.call(
            "GET",
            "/notifications",
            owner,
            params={"type": ["IntegrationTests"]},
        ).json()["notifications"]

    original_notices = (
        {row["uuid"] for row in notices()} if notifications_enabled else set()
    )
    api.call(
        "POST",
        "/instances/integration_tests",
        owner,
        status=HTTPStatus.NO_CONTENT,
    )
    state = api.wait(
        lambda: api.call("GET", path).json()["state"],
        lambda state: (
            state["integration_tests_datetime"]
            not in (None, before["integration_tests_datetime"])
            and state["integration_tests_status"]
            in {"Success", "Warning", "Error"}
        ),
        "API E2E operation did not publish its result",
        timeout=900,
    )
    assert state["integration_tests_status"] in {"Success", "Warning"}
    assert state["integration_tests_success_percentage"] == 100
    assert (
        state["last_successful_start_datetime"]
        == before["last_successful_start_datetime"]
    )
    if notifications_enabled:
        reports = api.wait(
            lambda: [
                row["big_text"]
                for row in notices()
                if row["uuid"] not in original_notices and row["big_text"]
            ],
            bool,
            "the API E2E pytest log did not reach the operation notification",
        )
        assert any(
            "::test_owner_controls_admin_role PASSED" in report
            for report in reports
        )


@pytest.mark.telegram
def test_telegram_webhook_rejects_unauthenticated_updates(api: Api) -> None:
    schema = api.call("GET", "/openapi.json").json()["paths"]
    if not any(
        path.endswith("/bot") and "post" in methods
        for path, methods in schema.items()
    ):
        pytest.skip("the target exposes no Telegram webhook")
    api.call(
        "POST", "/bot", json={"update_id": 1}, status=HTTPStatus.FORBIDDEN
    )


def test_instance_icon_is_owner_only(
    api: Api, user: Account, owner: str, admin: Identity
) -> None:
    current = api.call("GET", "/instances/settings", owner).json()["icon_uuid"]
    response = api.call("GET", f"/icons/{current}")
    assert response.headers["content-type"] == "image/png"
    payload = IconImage.upload(
        "Instance", str(uuid_pkg.uuid4()), IconImage.png()
    )
    for token in (user.token, admin.token):
        api.call(
            "POST",
            "/icons",
            token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_ROLE_NOT_ALLOWED,
            **payload,
        )
    api.call(
        "POST",
        "/icons",
        owner,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.INSTANCE_SETTINGS_NOT_FOUND,
        **payload,
    )


def test_live_instance_resource_sampling(
    api: Api, owner: str, pytestconfig: pytest.Config
) -> None:
    if not pytestconfig.getoption("--check-live-resources"):
        pytest.skip("use --check-live-resources on a target with Logporter")
    path = "/instances/resources"
    start = datetime.now(UTC).replace(second=0, microsecond=0)

    def samples() -> list[dict]:
        return api.call(
            "GET",
            path,
            owner,
            params={
                "start_datetime": start.isoformat(),
                "end_datetime": datetime.now(UTC).isoformat(),
            },
        ).json()

    sample = api.wait(
        samples, bool, "resource collector produced no samples", timeout=150
    )[-1]
    collected = datetime.fromisoformat(sample["create_datetime"])
    assert start <= collected <= datetime.now(UTC)
    assert collected.second == 0 and sample["pg_disk_percent"] > 0
    assert sample["pu_instance_network_speed_limit"] > 0
    for first, last, expected in (
        (collected, collected + timedelta(seconds=1), [sample]),
        (collected - timedelta(seconds=1), collected, []),
    ):
        result = api.call(
            "GET",
            path,
            owner,
            params={
                "start_datetime": first.isoformat(),
                "end_datetime": last.isoformat(),
            },
        ).json()
        assert result == expected
