import json
import re
import subprocess
import sys
from http import HTTPStatus
from os import environ
from pathlib import Path
from queue import Queue

import pytest
from pepeunit_client import AesGcmCipher
from pepeunit_client.enums import BackendTopicCommand, LogLevel
from pepeunit_client.file_manager import FileManager
from pepeunit_client.io_topics import IOTopics

from tests.api_e2e.client import Account, Api
from tests.api_e2e.contract import Error
from tests.api_e2e.device import Device
from tests.api_e2e.resources import Repository, Resources


def test_sdk_download_apply_env_and_store_ciphertext(
    api: Api, user: Account, other: Account, device: Device, tmp_path: Path
) -> None:
    device.connect()
    uuid = device.uuid
    profile = {"label": "sdk-profile", "limits": [5, 42]}
    api.call(
        "PATCH",
        f"/units/env/{uuid}",
        user.token,
        json={"env_json_string": json.dumps({"TEST_PROFILE": profile})},
        status=HTTPStatus.NO_CONTENT,
    )
    download = tmp_path / "received.env"
    device.client.download_env(str(download))
    assert FileManager.read_env(download)["TEST_PROFILE"] == profile
    device.command(BackendTopicCommand.ENV_UPDATE)
    api.wait(
        lambda: device.client.settings.TEST_PROFILE,
        lambda received: received == profile,
        "EnvUpdate did not reload SDK configuration",
    )

    cipher = AesGcmCipher()
    key = device.client.settings.PU_ENCRYPT_KEY
    value = json.dumps(profile)
    encrypted = cipher.aes_gcm_encode(value, key)
    device.client.set_state_storage(encrypted)
    storage = f"/units/get_state_storage/{uuid}"
    assert api.call("GET", storage, user.token).json() == encrypted
    assert (
        cipher.aes_gcm_decode(device.client.get_state_storage(), key) == value
    )
    api.call(
        "GET",
        storage,
        other.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_NOT_CREATOR,
    )
    api.call(
        "POST",
        f"/units/set_state_storage/{uuid}",
        device.token,
        json={
            "state": "x"
            * (api.instance["settings"]["pu_instance_cipher_max_length"] + 1)
        },
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.CIPHER_CONTENT_TOO_LONG,
    )
    assert device.client.get_state_storage() == encrypted
    device.client.set_state_storage("")
    assert api.call("GET", storage, user.token).json() == ""


def test_sdk_reports_state_and_syncs_all_log_levels(
    api: Api, user: Account, other: Account, device: Device
) -> None:
    device.connect()
    state = api.wait(
        device.report_state,
        lambda row: (
            row["current_commit_version"]
            == device.client.settings.PU_COMMIT_VERSION
        ),
        "SDK firmware state was not recorded",
    )
    assert state["unit_state"]["millis"] > 0

    logger = device.client.logger
    logger.reset_log()
    expected = {}
    for level in LogLevel:
        text = f"SDK log {level.value} {device.uuid}"
        getattr(logger, level.value.lower())(text, file_only=True)
        expected[text] = level.value
    params = {"uuid": device.uuid, "level": list(expected.values())}
    logs_path = "/units/log_list/"
    before = api.call("GET", logs_path, user.token, params=params).json()[
        "unit_logs"
    ]
    assert not expected.keys() & {row["text"] for row in before}
    device.command(BackendTopicCommand.LOG_SYNC)

    def synced() -> dict[str, str]:
        rows = api.call("GET", logs_path, user.token, params=params).json()[
            "unit_logs"
        ]
        return {
            row["text"]: row["level"]
            for row in rows
            if row["text"] in expected
        }

    api.wait(
        synced, lambda rows: rows == expected, "all SDK logs did not arrive"
    )
    api.call(
        "GET",
        logs_path,
        other.token,
        params=params,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_NOT_CREATOR,
    )
    export = api.call("GET", f"/units/logs/{device.uuid}", device.token)
    assert (
        f'filename="{state["name"]}.log"'
        in export.headers["content-disposition"]
    )
    lines = [
        line
        for line in export.text.splitlines()
        if line.split(" - ", 2)[-1] in expected
    ]
    assert len(lines) == len(expected)
    assert all(
        re.fullmatch(
            r"(DEBUG|INFO|WARNING|ERROR|CRITICAL) - .+ - SDK log .+", line
        )
        for line in lines
    )
    assert [line.split(" - ")[1] for line in lines] == sorted(
        line.split(" - ")[1] for line in lines
    )


def test_sdk_refreshes_io_topics_and_keeps_installed_commit(
    api: Api,
    user: Account,
    resources: Resources,
    universal_repo: Repository,
    tmp_path: Path,
) -> None:
    previous = Device.PREVIOUS_MANIFEST_COMMIT
    row = resources.unit(universal_repo, user.token, target_commit=previous)
    sdk = Device(api, user.token, row["uuid"], tmp_path)
    updates: Queue[dict[str, str]] = Queue()
    sdk.client.set_custom_update_handler(
        lambda _, payload: updates.put(payload)
    )
    try:
        sdk.connect()
        assert "bounded_counter" not in sdk.topics.input
        api.call(
            "PATCH",
            f"/units/{sdk.uuid}",
            user.token,
            json={"target_commit": universal_repo.head},
        )
        assert updates.get(timeout=api.EVENT_TIMEOUT) == {
            "command": "Update",
            "pu_commit_version": universal_repo.head,
        }
        assert "bounded_counter" not in sdk.topics.input
        sdk.command(BackendTopicCommand.IO_TOPICS_UPDATE)
        api.wait(
            lambda: sdk.topics.input,
            lambda topics: "bounded_counter" in topics,
            "SDK did not subscribe to the new manifest",
        )
        message = sdk.send_input("bounded_counter", b"4")
        assert message.qos == 1
        assert sdk.client.settings.PU_COMMIT_VERSION == previous

        rest = sdk.client.rest_client
        assert rest is not None
        archive = tmp_path / "update.tgz"
        rest.download_update(str(archive))
        sdk.client.update_device_program(str(archive))
        assert sdk.client.settings.PU_COMMIT_VERSION == universal_repo.head
        api.wait(
            sdk.report_state,
            lambda row: (
                row["current_commit_version"] == universal_repo.head
                and row["firmware_update_status"] == "Success"
            ),
            "the backend did not confirm the installed firmware",
        )
    finally:
        sdk.disconnect()


@pytest.mark.parametrize(
    ("action", "topic", "expected"),
    [
        ("subscribe", "input_counter", "allow"),
        ("publish", "output_counter", "allow"),
        ("publish", "input_counter", "deny"),
        ("subscribe", "output_counter", "deny"),
        ("subscribe", "other_input", "deny"),
        ("subscribe", "wildcard", "deny"),
        ("publish", "foreign_domain", "deny"),
        ("publish", "extra_level", "deny"),
        ("subscribe", "uppercase_uuid", "deny"),
    ],
)
def test_mqtt_unit_auth_is_directional_and_scoped(
    api: Api,
    device: Device,
    private_device: Device,
    action: str,
    topic: str,
    expected: str,
) -> None:
    valid_input = device.topics.input[Device.COUNTER_INPUT].topic
    domain = valid_input.split("/")[0]
    addresses = {
        "input_counter": valid_input,
        "output_counter": device.topics.output[Device.COUNTER_OUTPUT].topic,
        "other_input": private_device.topics.input[Device.COUNTER_INPUT].topic,
        "wildcard": f"{domain}/+",
        "foreign_domain": f"foreign.invalid/{device.input_uuid(Device.COUNTER_INPUT)}",
        "extra_level": f"{valid_input}/extra",
        "uppercase_uuid": f"{domain}/{device.input_uuid(Device.COUNTER_INPUT).upper()}",
    }
    response = api.call(
        "POST",
        "/units/auth",
        params={"action": action},
        json={"token": device.token, "topic": addresses[topic]},
    )
    assert response.json() == {"result": expected}


def test_mqtt_backend_identity_and_bad_action(
    api: Api, user: Account, device: Device
) -> None:
    topic = device.topics.input[Device.COUNTER_INPUT].topic
    domain = topic.split("/")[0]
    for action, address, token, result in (
        ("subscribe", topic, user.token, "deny"),
        ("subscribe", topic, "invalid-token", "deny"),
        ("publish", topic, api.config.backend_token, "allow"),
        ("subscribe", f"{domain}/+", api.config.backend_token, "allow"),
        ("publish", f"{domain}/+", api.config.backend_token, "deny"),
    ):
        if token:
            assert (
                api.call(
                    "POST",
                    "/units/auth",
                    params={"action": action},
                    json={"topic": address, "token": token},
                ).json()["result"]
                == result
            )
    api.call(
        "POST",
        "/units/auth",
        params={"action": "unsupported"},
        json={"topic": topic, "token": device.token},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
    )


def test_reset_restarts_the_sdk_device(
    api: Api, user: Account, unit: dict, tmp_path: Path
) -> None:
    uuid = unit["uuid"]
    env_file = Device.install_firmware(api, user.token, uuid, tmp_path)
    log_path = tmp_path / "process.log"
    environment = {
        name: value
        for name, value in environ.items()
        if not name.startswith(("PU_TEST_API_E2E_", "PU_GRAFANA_"))
    }
    with log_path.open("wb") as log:
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "tests.api_e2e.counter_program",
                str(env_file),
            ],
            env=environment,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    sdk_log = tmp_path / "log.ndjson"

    def startup_messages() -> set[str]:
        assert process.poll() is None, log_path.read_text(errors="replace")
        return {
            row["text"]
            for row in FileManager.iter_ndjson(sdk_log)
            if row["text"].startswith("Counter unit started: ")
        }

    try:
        started = api.wait(
            startup_messages, bool, "counter program did not start"
        )
        topics = IOTopics.from_yaml(
            api.call("GET", f"/units/io_topics/{uuid}", user.token).content
        )
        input_uuid = Device.io_uuid(topics.input[Device.COUNTER_INPUT])

        def report_state() -> str | None:
            api.call(
                "PATCH",
                f"/unit_ios/set_state_input/{input_uuid}",
                user.token,
                json={"state": "0"},
            )
            return api.call("GET", f"/units/{uuid}", user.token).json()[
                "current_commit_version"
            ]

        api.wait(
            report_state,
            lambda version: version == unit["target_commit"],
            "counter program did not send device state",
        )

        def reset_and_check() -> set[str]:
            current = startup_messages() - started
            if not current:
                api.call(
                    "POST",
                    f"/units/send_command_to_input_base_topic/{uuid}",
                    user.token,
                    params={"command": BackendTopicCommand.RESET.value},
                    status=HTTPStatus.NO_CONTENT,
                )
            return current

        api.wait(
            reset_and_check, bool, "Reset did not restart the counter program"
        )
    finally:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
