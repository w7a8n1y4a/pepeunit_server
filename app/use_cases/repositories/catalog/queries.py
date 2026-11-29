import uuid as uuid_pkg

from app.entities.identity.enums import AgentType
from app.entities.repositories.repository import Repo
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.repositories.catalog.details import RepositoryDetailsReader
from app.use_cases.repositories.ports.worktrees import RepositoryStore
from app.use_cases.repositories.shared.results import RepositoryDetails
from app.use_cases.shared.queries.filters import RepoQuery
from app.use_cases.shared.validation.values import is_valid_object


class ReadRepository:
    def __init__(
        self, *, identity: RequestIdentity, repo_repository: RepositoryStore
    ) -> None:
        self.identity = identity
        self.repo_repository = repo_repository

    def execute(self, uuid: uuid_pkg.UUID) -> Repo:
        self.identity.authorization.check_access(
            [AgentType.BOT, AgentType.USER]
        )
        repo = self.repo_repository.get(uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        self.identity.authorization.check_visibility(repo)
        return repo


class DescribeRepository:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        repo_repository: RepositoryStore,
        repository_details_reader: RepositoryDetailsReader,
    ) -> None:
        self.identity = identity
        self.repo_repository = repo_repository
        self.repository_details_reader = repository_details_reader

    def execute(self, uuid: uuid_pkg.UUID) -> RepositoryDetails:
        self.identity.authorization.check_access(
            [AgentType.BOT, AgentType.USER]
        )
        row = self.repo_repository.get_with_child_unit_count(uuid)
        is_valid_object(row, NotFoundEntity.REPO)
        repo, child_unit_count = row
        self.identity.authorization.check_visibility(repo)
        return self.repository_details_reader.describe(
            repo, int(child_unit_count)
        )


class ListRepositories:
    def __init__(
        self, *, identity: RequestIdentity, repo_repository: RepositoryStore
    ) -> None:
        self.identity = identity
        self.repo_repository = repo_repository

    def execute(
        self, filters: RepoQuery
    ) -> tuple[int, list[tuple[Repo, int]]]:
        self.identity.authorization.check_access(
            [AgentType.BOT, AgentType.USER]
        )
        if self.identity.current_agent.type == AgentType.BOT:
            filters.is_public_repository = True
        return self.repo_repository.list(filters)
