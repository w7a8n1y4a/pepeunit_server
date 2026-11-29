import uuid as uuid_pkg

from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.repositories.ports.worktrees import (
    GitWorktrees,
    RepositoryStore,
)
from app.use_cases.shared.errors import RepoError
from app.use_cases.shared.queries.filters import UnitQuery
from app.use_cases.shared.validation.values import is_valid_object


class RemoveRepository:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        git_repo_repository: GitWorktrees,
        repo_repository: RepositoryStore,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.git_repo_repository = git_repo_repository
        self.repo_repository = repo_repository
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID) -> None:
        self.identity.authorization.check_access([AgentType.USER])
        repo = self.repo_repository.get(uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        self.identity.authorization.check_ownership(
            repo, [OwnershipType.CREATOR]
        )
        _count, units = self.unit_repository.list(
            UnitQuery(repo_uuid=uuid, limit=1)
        )
        if units:
            msg = "Repo still has units"
            raise RepoError(msg, code=ErrorCode.REPO_HAS_UNITS)
        self.git_repo_repository.delete_repo(repo)
        self.repo_repository.delete(repo.uuid)
