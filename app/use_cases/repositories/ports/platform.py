from typing import Protocol

from app.entities.repositories.credentials import GitCredentials
from app.entities.repositories.repository import Repo


class GitProjectClient(Protocol):
    def get_cloning_url(self) -> str: ...

    def is_valid_token(self) -> bool: ...

    def get_repo_size(self) -> int: ...

    def get_releases(self) -> dict[str, list[tuple[str, str]]]: ...


class GitPlatform(Protocol):
    def client(
        self, project: Repo, credentials: GitCredentials | None
    ) -> GitProjectClient: ...
