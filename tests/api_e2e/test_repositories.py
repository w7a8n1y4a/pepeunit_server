import hmac
from http import HTTPStatus

import pytest

from tests.api_e2e.client import Account, Api
from tests.api_e2e.contract import Error
from tests.api_e2e.resources import Repository, Resources


def test_repository_discovery_commit_pages_and_manifest(
    api: Api, user: Account, universal_repo: Repository
) -> None:
    repo = universal_repo
    read = api.call("GET", f"/repo/{repo.uuid}").json()
    assert read["sync_status"] == "Updated"
    front = read["front_unit_yml_search"]
    assert read["is_have_front_unit_yml"] == (front is not None)
    if front is not None:
        assert front["execution_type"] == "interpreted"
        assert front["name"] == "universal-test-unit"
    params = {
        "uuids": [repo.uuid],
        "is_have_front_unit_yml": front is not None,
    }
    page = api.call("GET", "/repo", params=params).json()
    assert page["count"] == 1 and page["repos"][0]["uuid"] == repo.uuid
    assert (
        api.call(
            "GET",
            "/repo",
            params={**params, "is_have_front_unit_yml": front is None},
        ).json()["repos"]
        == []
    )
    url = f"/repo/branch_commits/{repo.uuid}"
    branch = {"repo_branch": repo.branch, "limit": 1}
    first = api.call("GET", url, user.token, params=branch).json()
    second = api.call(
        "GET", url, user.token, params={**branch, "offset": 1}
    ).json()
    tagged = api.call(
        "GET", url, user.token, params={**branch, "only_tag": True}
    ).json()
    assert first["count"] == second["count"] and first["count"] >= 2
    assert first["commits"][0]["commit"] == repo.head
    assert first["commits"][0]["commit"] != second["commits"][0]["commit"]
    assert 0 < tagged["count"] <= first["count"]
    assert tagged["commits"][0]["tag"]
    api.call(
        "GET",
        url,
        params=branch,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
    )
    api.call(
        "GET",
        url,
        user.token,
        params={"repo_branch": "missing-api-e2e", "limit": 1},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.GIT_REPO_BRANCH_NOT_FOUND,
    )
    platforms = api.call(
        "GET",
        f"/repo/available_platforms/{repo.uuid}",
        user.token,
        params={"branch": repo.branch, "target_tag": "missing-api-e2e"},
    ).json()
    assert platforms == []


def test_repository_validation_and_public_credentials(
    api: Api, user: Account, universal_repo: Repository
) -> None:
    payload = {
        "platform": "Gitlab",
        "is_public_repository": True,
        "repository_url": api.config.universal_repo,
    }
    api.call(
        "POST",
        "/repo",
        user.token,
        json=payload,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.REPO_URL_EXISTS,
    )
    api.call(
        "POST",
        "/repo",
        json=payload,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_AGENT_TYPE_NOT_ALLOWED,
    )
    for changes, error in (
        ({"repository_url": "not-a-git-url"}, Error.REPO_URL_INVALID),
        ({"is_public_repository": False}, Error.REPO_CREDENTIALS_INVALID),
    ):
        api.call(
            "POST",
            "/repo",
            user.token,
            json=payload | changes,
            status=HTTPStatus.UNPROCESSABLE_CONTENT,
            code=error,
        )
    repo_uuid = universal_repo.uuid
    api.call(
        "GET",
        f"/repo/get_credentials/{repo_uuid}",
        user.token,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.REPO_PUBLIC,
    )
    api.call(
        "PATCH",
        f"/repo/set_credentials/{repo_uuid}",
        user.token,
        json={"username": "unused", "pat_token": "unused"},
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.REPO_PUBLIC,
    )


@pytest.mark.parametrize("platform", ["Gitlab", "Github"])
def test_public_repository_sync_and_cleanup(
    api: Api,
    user: Account,
    other: Account,
    resources: Resources,
    platform: str,
) -> None:
    url = (
        api.config.gitlab_repo
        if platform == "Gitlab"
        else api.config.github_repo
    )
    repo = resources.repository(user.token, url, platform)
    path = f"/repo/{repo.uuid}"
    current = api.call("GET", path).json()
    assert current["platform"] == platform and current["repository_url"] == url
    assert (
        current["sync_error"] is None and current["local_repository_size"] > 0
    )
    if not repo.created:
        return
    api.call(
        "DELETE",
        path,
        other.token,
        status=HTTPStatus.FORBIDDEN,
        code=Error.ACCESS_NOT_CREATOR,
    )
    api.call(
        "PATCH",
        f"/repo/update_local_repository/{repo.uuid}",
        user.token,
        status=HTTPStatus.NO_CONTENT,
    )
    synced = resources.synced_repo(
        user.token, repo.uuid, current["sync_last_datetime"]
    )
    assert synced["sync_error"] is None and synced["local_repository_size"] > 0
    resources.remove(path)
    api.call(
        "GET",
        path,
        status=HTTPStatus.UNPROCESSABLE_CONTENT,
        code=Error.REPO_NOT_FOUND,
    )


def test_failed_sync_is_visible_in_rest(
    api: Api, user: Account, resources: Resources
) -> None:
    repo = resources.unavailable_repository(user.token)
    result = api.wait(
        lambda: api.call("GET", f"/repo/{repo['uuid']}").json(),
        lambda row: row["sync_status"] == "Error",
        "failed synchronization was not visible",
    )
    assert result["sync_error"] and result["sync_last_datetime"]


@pytest.mark.parametrize("platform", ["Gitlab", "Github"])
def test_private_repository_credentials(
    api: Api,
    user: Account,
    other: Account,
    resources: Resources,
    platform: str,
) -> None:
    if not api.config.private_repo_json:
        pytest.skip("private Git repository credentials were not provided")
    config = api.config.repository_spec(
        api.config.private_repo_json, "PU_TEST_API_E2E_PRIVATE_REPO_JSON"
    )
    specs = config.get("data")
    if not isinstance(specs, list) or not specs:
        pytest.fail(
            "Provide at least one private Git repository", pytrace=False
        )
    for spec in specs:
        if (
            not isinstance(spec, dict)
            or spec.get("platform") not in ("Gitlab", "Github")
            or any(
                not isinstance(spec.get(field), str) or not spec[field].strip()
                for field in ("link", "username", "pat_token")
            )
        ):
            pytest.fail(
                "Each private Git repository requires Gitlab or Github, a link, a username and a PAT",
                pytrace=False,
            )
    specs = [spec for spec in specs if spec["platform"] == platform]
    if not specs:
        pytest.skip(f"no private {platform} repository was configured")
    for spec in specs:
        credentials = {
            "username": spec["username"],
            "pat_token": spec["pat_token"],
        }
        repo = resources.repository(
            user.token, spec["link"], platform, credentials
        )
        path = f"/repo/{repo.uuid}"
        api.call(
            "GET",
            path,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_PRIVATE_REPO,
        )
        creds = f"/repo/get_credentials/{repo.uuid}"
        api.call(
            "PATCH",
            f"/repo/set_credentials/{repo.uuid}",
            user.token,
            json=credentials,
            status=HTTPStatus.NO_CONTENT,
        )
        result = api.call("GET", creds, user.token).json()
        assert result["status"] == "Valid"
        matches = hmac.compare_digest(
            result["credentials"]["pat_token"], credentials["pat_token"]
        )
        assert matches, "the stored token changed"
        assert api.call("GET", creds, other.token).json() is None
        api.call(
            "PATCH",
            f"/repo/update_local_repository/{repo.uuid}",
            other.token,
            status=HTTPStatus.FORBIDDEN,
            code=Error.ACCESS_NO_PLATFORM_CREDENTIALS,
        )
        if repo.created:
            api.call(
                "PATCH",
                f"/repo/set_credentials/{repo.uuid}",
                user.token,
                json={
                    "username": credentials["username"],
                    "pat_token": "invalid-api-e2e",
                },
                status=HTTPStatus.NO_CONTENT,
            )
            assert (
                api.call("GET", creds, user.token).json()["status"] == "Error"
            )
            api.call(
                "PATCH",
                f"/repo/update_local_repository/{repo.uuid}",
                user.token,
                status=HTTPStatus.FORBIDDEN,
                code=Error.ACCESS_PLATFORM_CREDENTIALS_STATUS,
            )
