import json
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime, timedelta
from http import HTTPStatus

import pytest

from tests.api_e2e.client import Account, Api, Identity
from tests.api_e2e.contract import Error
from tests.api_e2e.datapipe import DataPipe
from tests.api_e2e.device import Device
from tests.api_e2e.resources import Resources


def notification_events(lines: Iterator[str]) -> Iterator[dict]:
    deadline = time.monotonic() + Api.EVENT_TIMEOUT
    for line in lines:
        if time.monotonic() >= deadline:
            return
        if line.startswith("data: "):
            yield json.loads(line.removeprefix("data: "))


@contextmanager
def notification_stream(api: Api, token: str) -> Iterator[Iterator[str]]:
    with api.client.stream(
        "GET",
        api.url("/notifications/stream"),
        headers=api.headers(token),
    ) as stream:
        api.expect(stream, HTTPStatus.OK)
        assert stream.headers["content-type"].startswith("text/event-stream")
        lines = stream.iter_lines()
        assert next(lines) == ": connected"
        yield lines


@pytest.mark.notifications
def test_notification_settings_are_per_user(
    api: Api, user: Account, other: Account
) -> None:
    path = "/notifications/settings"
    before = api.call("GET", path, user.token).json()
    foreign = api.call("GET", path, other.token).json()
    assert before["user_uuid"] == user.uuid
    assert foreign["user_uuid"] == other.uuid

    changes = {
        "scheduled_notification_time": "06:05",
        "is_scheduled_alert_enable": False,
        "is_telegram_alert_enable": False,
        "is_data_pipe_alert_enable": True,
    }
    try:
        changed = api.call("PATCH", path, user.token, json=changes).json()
        assert {key: changed[key] for key in changes} == changes
        assert api.call("GET", path, other.token).json() == foreign
        bad = api.call(
            "PATCH",
            path,
            user.token,
            json={"scheduled_notification_time": "24:00"},
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
        ).json()
        assert bad["detail"][0]["loc"][-1] == "scheduled_notification_time"
        assert (
            api.call("GET", path, user.token).json()[
                "scheduled_notification_time"
            ]
            == "06:05"
        )
    finally:
        api.call(
            "PATCH",
            path,
            user.token,
            json={key: before[key] for key in changes},
        )
    for endpoint in (path, "/notifications"):
        api.call("GET", endpoint, status=HTTPStatus.FORBIDDEN)
    with api.client.stream(
        "GET", api.url("/notifications/stream")
    ) as response:
        assert response.status_code == HTTPStatus.FORBIDDEN


@pytest.mark.notifications
def test_repo_task_notification_stream_details_and_read_lifecycle(
    api: Api,
    user: Account,
    other: Account,
    admin: Identity,
) -> None:
    with api.temporary_account("notifier") as recipient, ExitStack() as stack:
        params = {"type": ["UpdateRepo"], "is_read": False}
        assert (
            api.call(
                "GET", "/notifications", recipient.token, params=params
            ).json()["count"]
            == 0
        )
        with notification_stream(api, recipient.token) as lines:
            Resources(api, stack).unavailable_repository(recipient.token)
            wanted = []
            for notice in notification_events(lines):
                if notice["type"] == "UpdateRepo":
                    wanted.append(notice)
                if len(wanted) == 2:
                    break
        assert len(wanted) == 2
        assert all(notice["user_uuid"] == recipient.uuid for notice in wanted)
        assert all(
            notice["small_text"] and notice["table_text"] for notice in wanted
        )
        assert "Error" in wanted[-1]["table_text"]
        page = api.call(
            "GET",
            "/notifications",
            recipient.token,
            params={**params, "limit": 1},
        ).json()
        assert page["count"] == 2 and len(page["notifications"]) == 1
        path = f"/notifications/{wanted[-1]['uuid']}"
        for token in (user.token, other.token, admin.token):
            api.call(
                "GET",
                path,
                token,
                status=HTTPStatus.FORBIDDEN,
                code=Error.ACCESS_NOT_CREATOR,
            )
            api.call(
                "PATCH",
                path + "/read",
                token,
                status=HTTPStatus.FORBIDDEN,
                code=Error.ACCESS_NOT_CREATOR,
            )
        assert (
            api.call("GET", path, recipient.token).json()["is_read"] is False
        )
        read = api.call("PATCH", path + "/read", recipient.token).json()
        assert read["is_read"] and read["read_datetime"]
        assert (
            api.call("PATCH", path + "/read", recipient.token).json() == read
        )
        assert (
            api.call("PATCH", "/notifications/read", recipient.token).json()
            == 1
        )
        assert (
            api.call("PATCH", "/notifications/read", recipient.token).json()
            == 0
        )
        assert (
            api.call(
                "GET", "/notifications", recipient.token, params=params
            ).json()["count"]
            == 0
        )


@pytest.mark.notifications
@pytest.mark.datapipe
def test_live_data_pipe_alert_reaches_only_the_unit_owner(
    api: Api,
    user: Account,
    other: Account,
    unit: dict,
    device: Device,
) -> None:
    device.connect()
    path = "/notifications/settings"
    before = api.call("GET", path, user.token).json()[
        "is_data_pipe_alert_enable"
    ]
    uuid = device.output_uuid(Device.COUNTER_OUTPUT)
    pipe = DataPipe(api, uuid, user.token)
    params = {"type": ["DataPipeAlert"]}
    try:
        api.call(
            "PATCH", path, user.token, json={"is_data_pipe_alert_enable": True}
        )
        pipe.activate("alerts_live")

        def send_and_read() -> list[dict]:
            device.publish(Device.COUNTER_OUTPUT, b"7")
            page = api.call(
                "GET", "/notifications", user.token, params=params
            ).json()
            return [
                row
                for row in page["notifications"]
                if unit["name"] in row["table_text"]
            ]

        with notification_stream(api, user.token) as lines:
            alerts = api.wait(
                send_and_read,
                bool,
                "DataPipe alert did not appear",
                timeout=75,
            )
            assert any(
                event["uuid"] == alerts[0]["uuid"]
                for event in notification_events(lines)
            )
        assert alerts[0]["type"] == "DataPipeAlert"
        assert alerts[0]["user_uuid"] == user.uuid
        assert "Data pipe alert" in alerts[0]["table_text"]
        assert alerts[0]["big_text"] is None
        result = api.call(
            "GET", "/notifications", other.token, params=params
        ).json()
        assert alerts[0]["uuid"] not in {
            row["uuid"] for row in result["notifications"]
        }
    finally:
        api.call(
            "PATCH",
            f"/unit_ios/{uuid}",
            user.token,
            json={"is_data_pipe_active": False},
        )
        api.call(
            "PATCH",
            path,
            user.token,
            json={"is_data_pipe_alert_enable": before},
        )


@pytest.mark.notifications
def test_daily_unit_summary_is_delivered_on_schedule(
    api: Api,
    user: Account,
    unit: dict,
    device: Device,
    pytestconfig: pytest.Config,
) -> None:
    if not pytestconfig.getoption("--check-scheduled"):
        pytest.skip("use --check-scheduled to wait for the next minute")
    device.connect()
    message = "Scheduled API E2E device error"
    params = {"uuid": device.uuid, "level": ["Error"]}

    def log_arrived() -> bool:
        rows = api.call(
            "GET", "/units/log_list/", user.token, params=params
        ).json()["unit_logs"]
        if any(row["text"] == message for row in rows):
            return True
        device.client.logger.error(message)
        return False

    api.wait(
        log_arrived,
        bool,
        "device error was not recorded before the notification schedule",
    )
    path = "/notifications/settings"
    before = api.call("GET", path, user.token).json()
    target = datetime.now(UTC) + timedelta(seconds=75)
    changes = {
        "is_scheduled_alert_enable": True,
        "scheduled_notification_time": target.strftime("%H:%M"),
    }
    try:
        with notification_stream(api, user.token) as lines:
            api.call("PATCH", path, user.token, json=changes)
            alerts = api.wait(
                lambda: api.call(
                    "GET",
                    "/notifications",
                    user.token,
                    params={"type": ["UnitDailySummary"]},
                ).json()["notifications"],
                lambda rows: any(
                    unit["name"] in row["table_text"] for row in rows
                ),
                "scheduled device summary was not published",
                timeout=95,
            )
            alert = next(
                row for row in alerts if unit["name"] in row["table_text"]
            )
            assert any(
                event["uuid"] == alert["uuid"]
                for event in notification_events(lines)
            )
    finally:
        api.call(
            "PATCH",
            path,
            user.token,
            json={key: before[key] for key in changes},
        )
