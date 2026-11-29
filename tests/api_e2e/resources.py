from contextlib import ExitStack
from dataclasses import dataclass
from http import HTTPStatus
from typing import Any

import pytest

from tests.api_e2e.client import Api


@dataclass(frozen=True)
class Repository:
    uuid: str
    branch: str
    head: str
    created: bool


class Resources:
    def __init__(self, api: Api, stack: ExitStack) -> None:
        self.api = api
        self.stack = stack
        self.deletions: dict[str, str] = {}

    def create(
        self,
        path: str,
        token: str,
        data: dict[str, Any],
        *,
        delete_prefix: str | None = None,
    ) -> dict[str, Any]:
        result = self.api.call(
            "POST", path, token, status=HTTPStatus.CREATED, json=data
        ).json()
        self.track(f"{delete_prefix or path}/{result['uuid']}", token)
        return result

    def track(self, path: str, token: str) -> None:
        self.deletions[path] = token
        self.stack.callback(self.remove, path)

    def remove(self, path: str) -> None:
        token = self.deletions.get(path)
        if token is None:
            return
        self.api.call("DELETE", path, token, status=HTTPStatus.NO_CONTENT)
        del self.deletions[path]

    def repository(
        self,
        token: str,
        url: str,
        platform: str,
        credentials: dict[str, str] | None = None,
    ) -> Repository:
        results = self.api.call(
            "GET", "/repo", token, params={"search_string": url}
        ).json()["repos"]
        existing = next(
            (row for row in results if row["repository_url"] == url), None
        )
        if existing is not None and credentials is not None:
            pytest.skip(
                "the configured private repository is already registered"
            )
        if existing is None:
            row = self.create(
                "/repo",
                token,
                {
                    "repository_url": url,
                    "is_public_repository": credentials is None,
                    "platform": platform,
                    "credentials": credentials,
                },
            )
        else:
            row = existing
        repo_uuid = row["uuid"]
        synced = self.synced_repo(token, repo_uuid)
        branch = synced["branches"][0]
        commits = self.api.call(
            "GET",
            f"/repo/branch_commits/{repo_uuid}",
            token,
            params={"repo_branch": branch, "limit": 1},
        ).json()
        return Repository(
            repo_uuid,
            branch,
            commits["commits"][0]["commit"],
            existing is None,
        )

    def unavailable_repository(self, token: str) -> dict[str, Any]:
        return self.create(
            "/repo",
            token,
            {
                "platform": "Gitlab",
                "is_public_repository": True,
                "repository_url": f"https://{self.api.run_id}.invalid/{self.api.name('fail')}.git",
            },
        )

    def synced_repo(
        self, token: str, repo_uuid: str, previous_sync: str | None = None
    ) -> dict[str, Any]:
        def finished(row: dict[str, Any]) -> bool:
            return (
                row["sync_status"] in {"Updated", "Error"}
                and row["sync_last_datetime"] != previous_sync
            )

        result = self.api.wait(
            lambda: self.api.call("GET", f"/repo/{repo_uuid}", token).json(),
            finished,
            f"repository {repo_uuid} sync did not finish",
            timeout=self.api.REPO_TIMEOUT,
        )
        assert result["sync_status"] == "Updated", (
            f"repository {repo_uuid} did not synchronize"
        )
        assert result["branches"]
        return result

    @staticmethod
    def unit_payload(
        repo: Repository,
        name: str,
        visibility: str = "Public",
        **updates,
    ) -> dict[str, Any]:
        return {
            "name": name,
            "repo_uuid": repo.uuid,
            "target_branch": repo.branch,
            "target_commit": repo.head,
            "visibility_level": visibility,
            "is_auto_update_unit": False,
            "is_only_tag_update": False,
            **updates,
        }

    def unit(
        self,
        repo: Repository,
        token: str,
        visibility: str = "Public",
        **updates,
    ) -> dict[str, Any]:
        name = self.api.name("unit")
        return self.create(
            "/units",
            token,
            self.unit_payload(repo, name, visibility, **updates),
        )
