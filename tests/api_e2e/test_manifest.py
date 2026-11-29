from http import HTTPStatus

import pytest
import yaml

from tests.api_e2e.client import Account, Api
from tests.api_e2e.contract import Error


@pytest.mark.parametrize(
    "name",
    ["unit.yml", "base_io.yml", "field_declarations.yml", "nested_fields.yml"],
)
def test_manifest_schema(api: Api, user: Account, name: str) -> None:
    files = {"file": (name, (api.DATA / "unit_manifest" / name).read_bytes())}
    assert (
        api.call(
            "POST", "/unit_manifests/validate", user.token, files=files
        ).json()
        == []
    )
    assert (
        api.call("POST", "/unit_manifests/validate", files=files).json() == []
    )


@pytest.mark.parametrize(
    ("document", "code"),
    [
        (b"contract_version: [", Error.GIT_REPO_UNIT_MANIFEST_INVALID),
        (
            b"contract_version: v1\ncontract_version: v1\n",
            Error.GIT_REPO_UNIT_MANIFEST_INVALID,
        ),
        (b"contract_version: future", Error.GIT_REPO_UNIT_MANIFEST_INVALID),
        (b" " * (1024 * 1024 + 1), Error.GIT_REPO_UNIT_MANIFEST_TOO_LARGE),
    ],
    ids=["syntax", "duplicate", "future", "size"],
)
def test_manifest_document_errors(
    api: Api, user: Account, document: bytes, code: Error
) -> None:
    errors = api.call(
        "POST",
        "/unit_manifests/validate",
        user.token,
        files={"file": ("unit.yml", document)},
    ).json()
    assert [error["error_code"] for error in errors] == [code]


@pytest.mark.parametrize(
    ("section", "name", "declaration", "path"),
    [
        ("input", "not/a/topic", {"type": "int"}, ["input", "not/a/topic"]),
        ("env", "PU_DOMAIN", {"type": "string"}, ["env", "PU_DOMAIN"]),
        (
            "output",
            "temperature",
            {"type": "string", "unit": "Cel"},
            ["output", "temperature", "unit"],
        ),
    ],
)
def test_manifest_error_paths(
    api: Api,
    user: Account,
    section: str,
    name: str,
    declaration: dict,
    path: list,
) -> None:
    original = yaml.safe_load(
        (api.DATA / "unit_manifest" / "unit.yml").read_bytes()
    )
    original.setdefault(section, {})[name] = declaration
    response = api.call(
        "POST",
        "/unit_manifests/validate",
        user.token,
        files={"file": ("unit.yml", yaml.safe_dump(original).encode())},
    )
    assert any(
        error["path"][: len(path)] == path and error["error_code"]
        for error in response.json()
    )


def test_readme_is_markdown_and_requires_a_user(
    api: Api, user: Account
) -> None:
    files = {
        "file": (
            "unit.yml",
            (api.DATA / "unit_manifest" / "unit.yml").read_bytes(),
        )
    }
    response = api.call(
        "POST", "/unit_manifests/readme", user.token, files=files
    )
    assert response.headers["content-type"].startswith("text/markdown")
    assert response.text.startswith("# room-thermometer")
    for section in (
        "## Installation",
        "## Work algorithm",
        "## Environment",
        "## Output",
        "Cel",
    ):
        assert section in response.text
    api.call(
        "POST",
        "/unit_manifests/readme",
        files=files,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
    )
    api.call(
        "POST",
        "/unit_manifests/readme",
        user.token,
        files={"file": ("unit.yml", b"contract_version: future")},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.GIT_REPO_UNIT_MANIFEST_INVALID,
    )
