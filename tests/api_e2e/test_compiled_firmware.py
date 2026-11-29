import io
import json
import zipfile
from http import HTTPStatus
from pathlib import Path
from queue import Queue

import pytest
from pepeunit_client import PepeunitClient
from pepeunit_client.enums import BackendTopicCommand
from pepeunit_client.file_manager import FileManager

from tests.api_e2e.client import Account, Api
from tests.api_e2e.contract import Error
from tests.api_e2e.resources import Repository, Resources


def test_compiled_release_validation_and_device_update_command(
    api: Api,
    user: Account,
    resources: Resources,
    tmp_path: Path,
    pytestconfig: pytest.Config,
) -> None:
    raw_spec = pytestconfig.getoption("--compiled-repo-json")
    if not raw_spec:
        pytest.skip("provide --compiled-repo-json for compiled releases")
    spec = api.config.repository_spec(raw_spec, "--compiled-repo-json")
    source = resources.repository(
        user.token, spec["url"], spec["git_platform"]
    )
    repo = Repository(
        source.uuid, spec["branch"], spec["tagged_commit"], source.created
    )
    platform = spec["firmware_platform"]
    available = api.call(
        "GET",
        f"/repo/available_platforms/{repo.uuid}",
        user.token,
        params={"branch": repo.branch, "target_tag": spec["tag"]},
    ).json()
    assert {"name": platform, "link": spec["asset_url"]} in available
    assert (
        api.call("GET", f"/repo/{repo.uuid}").json()["front_unit_yml_search"][
            "execution_type"
        ]
        == "compiled"
    )

    payload = resources.unit_payload(repo, api.name("compiled"), "Private")
    for changes, error in (
        (
            {"target_firmware_platform": "missing-platform"},
            Error.GIT_REPO_PLATFORM_NOT_FOUND,
        ),
        (
            {
                "target_firmware_platform": platform,
                "target_commit": spec["untagged_commit"],
            },
            Error.GIT_REPO_COMMIT_WITHOUT_TAG,
        ),
    ):
        api.call(
            "POST",
            "/units",
            user.token,
            json=payload | changes,
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=error,
        )
    unit = resources.create(
        "/units", user.token, payload | {"target_firmware_platform": platform}
    )
    assert (
        unit["is_compilable_unit"]
        and unit["target_firmware_platform"] == platform
    )
    uuid = unit["uuid"]
    path = f"/units/firmware/zip/{uuid}"
    selected = api.call(
        "GET", f"/units/get_selected_version/{uuid}", user.token
    ).json()
    assert selected == {"commit": repo.head, "tag": spec["tag"]}
    api.call(
        "GET",
        path,
        user.token,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.GIT_REPO_ENV_UNRESOLVED,
    )
    api.call(
        "PATCH",
        f"/units/env/{uuid}",
        user.token,
        json={"env_json_string": json.dumps(spec["required_env"])},
        status=HTTPStatus.NO_CONTENT,
    )
    archive = io.BytesIO(api.call("GET", path, user.token).content)
    with zipfile.ZipFile(archive) as firmware:
        assert firmware.namelist() == [".env"]
        env_path = tmp_path / ".env"
        env_path.write_bytes(firmware.read(".env"))
    env = FileManager.read_env(env_path)
    assert env["PU_COMMIT_VERSION"] == repo.head
    assert {key: env[key] for key in spec["required_env"]} == spec[
        "required_env"
    ]
    sdk = PepeunitClient(
        str(env_path),
        str(tmp_path / "unit.log"),
        enable_mqtt=True,
        ff_version_check_enable=False,
        ff_console_log_enable=False,
    )
    commands: Queue[dict] = Queue()
    sdk.set_custom_update_handler(lambda _, message: commands.put(message))
    mqtt = sdk.mqtt_client
    assert mqtt is not None
    try:
        sdk.connect()

        def send_and_receive() -> dict | None:
            api.call(
                "POST",
                f"/units/send_command_to_input_base_topic/{uuid}",
                user.token,
                params={"command": BackendTopicCommand.UPDATE.value},
                status=HTTPStatus.NO_CONTENT,
            )
            return commands.get_nowait() if not commands.empty() else None

        received = api.wait(
            send_and_receive,
            bool,
            "SDK did not receive the compiled release URL",
        )
        assert received == {
            "command": "Update",
            "pu_commit_version": repo.head,
            "compiled_firmware_link": spec["asset_url"],
        }
    finally:
        mqtt.disconnect()
