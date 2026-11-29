import io
import json
import tarfile
import zipfile
from http import HTTPStatus

import pytest
from pepeunit_client.file_manager import FileManager
from pepeunit_client.io_topics import IOTopics

from tests.api_e2e.client import Account, Api, Identity
from tests.api_e2e.contract import Error
from tests.api_e2e.device import Device
from tests.api_e2e.images import IconImage
from tests.api_e2e.resources import Repository, Resources


def test_unit_lifecycle_and_repo_reference(
    api: Api,
    user: Account,
    other: Account,
    admin: Identity,
    owner: str,
    resources: Resources,
    universal_repo: Repository,
) -> None:
    repo = universal_repo
    name = api.name("unit")
    payload = resources.unit_payload(repo, name)
    row = resources.create("/units", user.token, payload)
    path = f"/units/{row['uuid']}"
    assert row["creator_uuid"] == user.uuid and row["repo_uuid"] == repo.uuid
    api.call(
        "POST",
        "/units",
        user.token,
        json=payload,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.UNIT_NAME_NOT_UNIQUE,
    )
    same_name = resources.create("/units", other.token, payload)
    assert same_name["uuid"] != row["uuid"]
    assert api.call("GET", path).json()["name"] == name

    for token in (other.token, admin.token, owner):
        api.call(
            "PATCH",
            path,
            token,
            json={"name": api.name("renamed")},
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
    new_name = api.name("renamed")
    updated = api.call(
        "PATCH", path, user.token, json={"name": new_name}
    ).json()
    assert updated["name"] == new_name
    page = api.call("GET", "/units", params={"search_string": new_name}).json()
    assert page["count"] == 1 and page["units"][0]["uuid"] == row["uuid"]
    assert (
        api.call("GET", f"/repo/{repo.uuid}").json()["child_unit_count"] >= 2
    )
    if repo.created:
        api.call(
            "DELETE",
            f"/repo/{repo.uuid}",
            user.token,
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=Error.REPO_HAS_UNITS,
        )
    resources.remove(path)
    api.call(
        "GET",
        path,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.UNIT_NOT_FOUND,
    )


@pytest.mark.parametrize(
    ("changes", "error"),
    [
        ({"target_branch": "no-such-branch"}, Error.GIT_REPO_BRANCH_NOT_FOUND),
        ({"target_commit": None}, Error.UNIT_MANUAL_UPDATE_BRANCH_COMMIT),
        ({"target_commit": "0" * 40}, Error.GIT_REPO_COMMIT_NOT_IN_BRANCH),
        ({"name": "x"}, Error.UNIT_NAME_INVALID),
    ],
)
def test_unit_creation_errors(
    api: Api,
    user: Account,
    universal_repo: Repository,
    changes: dict,
    error: Error,
) -> None:
    payload = (
        Resources.unit_payload(universal_repo, api.name("unit")) | changes
    )
    api.call(
        "POST",
        "/units",
        user.token,
        json=payload,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=error,
    )


@pytest.mark.parametrize("visibility", ["Public", "Internal", "Private"])
def test_unit_and_io_visibility(
    api: Api,
    user: Account,
    other: Account,
    admin: Identity,
    owner: str,
    universal_repo: Repository,
    resources: Resources,
    visibility: str,
) -> None:
    row = resources.unit(universal_repo, user.token, visibility)
    uuid = row["uuid"]
    env = api.call("GET", f"/units/env/{uuid}", user.token).json()
    ios = api.call(
        "GET", "/unit_ios", user.token, params={"unit_uuid": uuid}
    ).json()
    io_uuid = next(
        io["uuid"]
        for io in ios["unit_ios"]
        if io["topic_name"] == Device.COUNTER_OUTPUT
    )
    actors = [
        (None, visibility == "Public"),
        (other.token, visibility != "Private"),
        (admin.token, visibility != "Private"),
        (owner, visibility != "Private"),
        (user.token, True),
        (env["PU_AUTH_TOKEN"], True),
    ]
    for token, allowed in actors:
        status = HTTPStatus.OK if allowed else HTTPStatus.FORBIDDEN
        api.call("GET", f"/units/{uuid}", token, status=status)
        api.call("GET", f"/unit_ios/{io_uuid}", token, status=status)
        units = api.call(
            "GET", "/units", token, params={"uuids": [uuid]}
        ).json()
        assert units["count"] == int(allowed)
        assert [row["uuid"] for row in units["units"]] == (
            [uuid] if allowed else []
        )
        response = api.call(
            "GET", "/unit_ios", token, params={"uuids": [io_uuid]}
        ).json()
        assert response["count"] == int(allowed)


def test_unit_lists_output_ios_and_paginates(
    api: Api, user: Account, unit: dict
) -> None:
    params = {"uuids": [unit["uuid"]], "limit": 1}
    result = api.call("GET", "/units", user.token, params=params).json()
    assert result["count"] == 1 and result["units"][0]["unit_ios"] == []
    with_io = api.call(
        "GET",
        "/units",
        user.token,
        params={
            **params,
            "is_include_output_unit_ios": True,
            "unit_io_type": ["Output"],
        },
    ).json()
    outputs = with_io["units"][0]["unit_ios"]
    assert Device.COUNTER_OUTPUT in {node["topic_name"] for node in outputs}
    assert all(node["type"] == "Output" for node in outputs)
    empty = api.call(
        "GET", "/units", user.token, params={**params, "offset": 1}
    ).json()
    assert empty == {"count": 1, "units": []}


def test_unit_environment_round_trip_and_wire_formats(
    api: Api, user: Account, other: Account, unit: dict
) -> None:
    path = f"/units/env/{unit['uuid']}"
    response = api.call("GET", path, user.token)
    original = response.json()
    assert original["TEST_PROFILE"] == {"label": "station", "limits": [0, 100]}
    assert "PUC_WIFI_PASS" not in original
    token = original["PU_AUTH_TOKEN"]
    for outsider, code in (
        (None, Error.ACCESS_AGENT_TYPE_NOT_ALLOWED),
        (other.token, Error.ACCESS_NOT_CREATOR),
    ):
        api.call("GET", path, outsider, status=HTTPStatus.FORBIDDEN, code=code)

    profile = {"label": "a\"'\\\nβ", "limits": [2, 5]}
    payload = {"env_json_string": json.dumps({"TEST_PROFILE": profile})}
    api.call(
        "PATCH", path, user.token, json=payload, status=HTTPStatus.NO_CONTENT
    )
    assert api.call("GET", path, user.token).json()["TEST_PROFILE"] == profile
    plain = api.call("GET", path, token)
    assert plain.headers["content-type"].startswith("text/plain")
    assert FileManager.parse_env(plain.text)["TEST_PROFILE"] == profile
    size = api.call("GET", path + "/max_size", token).json()["max_chars"]
    assert size >= len(plain.text)
    api.call(
        "PATCH",
        path,
        user.token,
        json={"env_json_string": '{"DELAY_PUB_MSG": -1}'},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
    )
    assert api.call("GET", path, user.token).json()["TEST_PROFILE"] == profile
    api.call("DELETE", path, user.token, status=HTTPStatus.NO_CONTENT)
    assert (
        api.call("GET", path, user.token).json()["TEST_PROFILE"]
        == original["TEST_PROFILE"]
    )


def test_firmware_downloads_zip_tar_and_rejects_invalid_compression(
    api: Api, user: Account, other: Account, unit: dict
) -> None:
    uuid = unit["uuid"]
    path = f"/units/firmware/zip/{uuid}"
    env_path = f"/units/env/{uuid}"
    api.call(
        "PATCH",
        env_path,
        user.token,
        json={"env_json_string": "{}"},
        status=HTTPStatus.NO_CONTENT,
    )
    token = api.call("GET", env_path, user.token).json()["PU_AUTH_TOKEN"]
    expected = api.call("GET", env_path, token).content
    api.call(
        "GET",
        path,
        other.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_NOT_CREATOR,
    )
    with zipfile.ZipFile(
        io.BytesIO(api.call("GET", path, user.token).content)
    ) as archive:
        assert archive.read(".env") == expected
        assert "unit.yml" in archive.namelist()
        assert "io_topics.yml" not in archive.namelist()
    with tarfile.open(
        fileobj=io.BytesIO(
            api.call("GET", f"/units/firmware/tar/{uuid}", token).content
        )
    ) as archive:
        member = archive.extractfile(
            next(
                member
                for member in archive.getmembers()
                if member.name.removeprefix("./") == ".env"
            )
        )
        assert member is not None
        assert member.read() == expected
    for param, error in (
        ("wbits", Error.UNIT_WBITS_INVALID),
        ("level", Error.UNIT_LEVEL_INVALID),
    ):
        api.call(
            "GET",
            f"/units/firmware/tgz/{uuid}",
            user.token,
            params={param: 99},
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=error,
        )


def test_version_preview_detects_schema_changes_and_preserves_existing_io(
    api: Api,
    user: Account,
    other: Account,
    resources: Resources,
    universal_repo: Repository,
) -> None:
    previous = Device.PREVIOUS_MANIFEST_COMMIT
    unit = resources.unit(universal_repo, user.token)
    uuid = unit["uuid"]
    topics_path = f"/units/io_topics/{uuid}"
    before = api.call("GET", topics_path, user.token)
    assert before.headers["content-type"].startswith("application/yaml")
    assert "io_topics.yml" in before.headers["content-disposition"]
    old_topics = IOTopics.from_yaml(before.content)
    assert "bounded_counter" in old_topics.input
    removed_uuid = Device.io_uuid(old_topics.output["binary_output"])
    preview_path = f"/units/check_manual_update/{uuid}"
    data = {"target_commit": previous}
    api.call(
        "POST",
        preview_path,
        other.token,
        json=data,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_NOT_CREATOR,
    )
    preview = api.call("POST", preview_path, user.token, json=data).json()
    assert preview["selected_commit"] == universal_repo.head
    assert preview["target_commit"] == previous
    assert {
        ("removed", ("output", "binary_output")),
        ("removed", ("env", "TEST_PROFILE")),
    } <= {(item["kind"], tuple(item["path"])) for item in preview["warnings"]}
    for endpoint in ("get_selected_version", "get_target_version"):
        assert (
            api.call("GET", f"/units/{endpoint}/{uuid}", user.token).json()[
                "commit"
            ]
            == universal_repo.head
        )
    current = api.call("PATCH", f"/units/{uuid}", user.token, json=data).json()
    assert current["target_commit"] == previous
    topics = IOTopics.from_yaml(
        api.call("GET", topics_path, user.token).content
    )
    assert (
        topics.input[Device.COUNTER_INPUT].topic
        == old_topics.input[Device.COUNTER_INPUT].topic
    )
    assert topics.input[Device.COUNTER_INPUT].qos == 0
    assert "bounded_counter" not in topics.input
    api.call(
        "GET",
        f"/unit_ios/{removed_uuid}",
        user.token,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.UNIT_IO_NOT_FOUND,
    )

    auto = api.call(
        "PATCH",
        f"/units/{uuid}",
        user.token,
        json={"is_auto_update_unit": True, "is_only_tag_update": False},
    ).json()
    assert auto["is_auto_update_unit"] and auto["target_commit"] is None
    api.call(
        "POST",
        preview_path,
        user.token,
        json=data,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.UNIT_UPDATE_PREVIEW_MANUAL_ONLY,
    )


def test_unit_icon_is_removed_with_its_unit(
    api: Api, user: Account, other: Account, unit: dict, resources: Resources
) -> None:
    content = IconImage.png(color="#012345")
    payload = IconImage.upload("Unit", unit["uuid"], content)
    api.call(
        "POST",
        "/icons",
        other.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_NOT_CREATOR,
        **payload,
    )
    icon = api.call(
        "POST", "/icons", user.token, status=HTTPStatus.CREATED, **payload
    ).json()
    assert api.call("GET", f"/icons/{icon['uuid']}").content == content
    resources.remove(f"/units/{unit['uuid']}")
    api.call(
        "GET",
        f"/icons/{icon['uuid']}",
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.ICON_NOT_FOUND,
    )


def test_legacy_commit_without_manifest_is_rejected(
    api: Api, user: Account, universal_repo: Repository
) -> None:
    payload = Resources.unit_payload(
        universal_repo,
        api.name("legacy"),
        target_commit="7b5804d4e945f87d0925c0480706a2c88320fce2",
    )
    api.call(
        "POST",
        "/units",
        user.token,
        json=payload,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.GIT_REPO_FILE_NOT_FOUND,
    )
