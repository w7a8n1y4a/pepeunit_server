import json
import re
from contextlib import ExitStack
from http import HTTPStatus
from pathlib import Path
from queue import Queue

import pytest
from pepeunit_client import AesGcmCipher
from pepeunit_client.enums import BackendTopicCommand, LogLevel
from pepeunit_client.file_manager import FileManager

from tests.api_e2e.client import Account, Api, Identity
from tests.api_e2e.contract import Error
from tests.api_e2e.device import CounterProcess, Device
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
    with CounterProcess(api, user.token, uuid, env_file).running() as process:
        process.wait_for_version(unit["target_commit"])
        started = process.startups()
        assert started

        def reset_and_check() -> set[str]:
            current = process.startups() - started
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


def test_sdk_restarts_and_applies_environment_on_same_commit_update(
    api: Api, user: Account, unit: dict, tmp_path: Path
) -> None:
    uuid = unit["uuid"]
    commit = unit["target_commit"]
    env_file = Device.install_firmware(api, user.token, uuid, tmp_path)
    profile = {"label": "firmware-update", "limits": [5, 42]}
    with CounterProcess(api, user.token, uuid, env_file).running() as process:
        process.wait_for_version(commit)
        started = process.startups()
        assert started
        api.call(
            "PATCH",
            f"/units/env/{uuid}",
            user.token,
            json={"env_json_string": json.dumps({"TEST_PROFILE": profile})},
            status=HTTPStatus.NO_CONTENT,
        )
        api.call(
            "PATCH",
            f"/units/{uuid}",
            user.token,
            json={"target_commit": commit},
        )
        process.wait_for_restart(started)
        assert FileManager.read_env(env_file)["TEST_PROFILE"] == profile
        process.wait_for_version(commit, installed=True)


@pytest.mark.isolated
def test_bulk_firmware_update_is_applied_by_both_running_sdks(
    api: Api,
    user: Account,
    admin: Identity,
    resources: Resources,
    universal_repo: Repository,
    tmp_path: Path,
) -> None:
    prior = Device.PREVIOUS_MANIFEST_COMMIT
    log_length = 128
    with ExitStack() as stack:
        devices = []
        for only_tags in (False, True):
            row = resources.unit(
                universal_repo, user.token, target_commit=prior
            )
            uuid = row["uuid"]
            env_file = Device.install_firmware(
                api, user.token, uuid, tmp_path / uuid
            )
            api.call(
                "PATCH",
                f"/units/{uuid}",
                user.token,
                json={
                    "is_auto_update_unit": True,
                    "is_only_tag_update": only_tags,
                },
            )
            selected = api.call(
                "GET",
                f"/units/get_selected_version/{uuid}",
                user.token,
            ).json()
            expected = api.call(
                "GET",
                f"/repo/branch_commits/{universal_repo.uuid}",
                user.token,
                params={
                    "repo_branch": universal_repo.branch,
                    "only_tag": only_tags,
                    "limit": 1,
                },
            ).json()["commits"][0]
            assert selected["commit"] == expected["commit"]
            assert selected["commit"] != prior
            if only_tags:
                assert selected["tag"] == expected["tag"]
            process = stack.enter_context(
                CounterProcess(api, user.token, uuid, env_file).running()
            )
            process.wait_for_version(prior)
            started = process.startups()
            assert started
            api.call(
                "PATCH",
                f"/units/env/{uuid}",
                user.token,
                json={
                    "env_json_string": json.dumps(
                        {"PU_MAX_LOG_LENGTH": log_length}
                    )
                },
                status=HTTPStatus.NO_CONTENT,
            )
            devices.append((process, selected["commit"], started))

        api.call(*Api.BULK_FIRMWARE, admin.token, status=HTTPStatus.NO_CONTENT)

        for process, commit, started in devices:
            process.wait_for_restart(started)
            installed = FileManager.read_env(process.env_file)
            assert installed["PU_COMMIT_VERSION"] == commit
            assert installed["PU_MAX_LOG_LENGTH"] == log_length
            process.wait_for_version(commit, installed=True)
