import uuid as uuid_pkg
from dataclasses import dataclass
from typing import Protocol

from app.entities.devices.manifest.definition import (
    ManifestDictionary,
    UnitDefinition,
)
from app.entities.repositories.repository import Repo
from app.use_cases.repositories.shared.location import LocalGitProject
from app.use_cases.shared.queries.filters import RepoQuery


class RepositoryStore(Protocol):
    def create(self, obj: Repo) -> Repo: ...

    def delete(self, uuid: uuid_pkg.UUID) -> None: ...

    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> Repo | None: ...

    def get_all(self) -> list[Repo]: ...

    def get_all_count(self) -> int: ...

    def get_with_child_unit_count(
        self, repo_uuid: uuid_pkg.UUID
    ) -> tuple[Repo, int] | None: ...

    def is_unique_url(self, url: str) -> None: ...

    def list(
        self, filters: RepoQuery
    ) -> tuple[int, list[tuple[Repo, int]]]: ...

    def update(self, uuid: uuid_pkg.UUID, obj: Repo) -> Repo: ...


@dataclass(frozen=True, slots=True, kw_only=True)
class GitRevision:
    branch: str
    pinned_commit: str | None
    tags_only: bool


class GitRevisions(Protocol):
    def select_revision(
        self, repo: Repo | LocalGitProject, revision: GitRevision
    ) -> tuple[str, str | None]: ...


class GitWorktrees(Protocol):
    def sync(self, repo: Repo, url: str) -> None: ...

    def delete_repo(self, repo: Repo) -> None: ...

    def get_branch_tagged_commits_page(
        self,
        repo: Repo | LocalGitProject,
        branch: str,
        offset: int,
        limit: int,
    ) -> list[dict]: ...

    def get_branches(self, repo: Repo | LocalGitProject) -> list[str]: ...

    def get_commit_with_tag(
        self, repo: Repo | LocalGitProject, branch: str, commit: str
    ) -> dict | None: ...

    def get_file_bytes(self, repo: Repo, commit: str, path: str) -> bytes: ...

    def get_front_commit(self, repo: Repo) -> str | None: ...

    def get_local_repo(self) -> list[str]: ...

    def local_repository_size(self, repo: Repo) -> int: ...

    def query_branch_commits(
        self,
        repo: Repo | LocalGitProject,
        branch: str,
        offset: int,
        limit: int,
        *,
        only_tag: bool,
        search: str | None,
    ) -> tuple[int, list[dict]]: ...


class ManifestDocuments(Protocol):
    def read_manifest(
        self, content: bytes
    ) -> tuple[UnitDefinition, ManifestDictionary]: ...
