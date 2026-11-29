from dataclasses import dataclass

from app.entities.repositories.repository import Repo


@dataclass(kw_only=True, slots=True)
class CommitSummary:
    commit: str
    summary: str
    tag: str | None = None


@dataclass(kw_only=True, slots=True)
class CommitPage:
    count: int
    commits: list[CommitSummary]


@dataclass(kw_only=True, slots=True)
class RepositoryDetails:
    repository: Repo
    branches: list[str]
    child_unit_count: int
