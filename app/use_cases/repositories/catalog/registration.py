from datetime import UTC, datetime

from app.entities.identity.enums import AgentType
from app.entities.repositories.repository import Repo
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.accounts import IconStore, UserStore
from app.use_cases.repositories.catalog.validation import (
    RepositoryRestrictions,
)
from app.use_cases.repositories.credentials.management import (
    VerifyRepositoryCredentials,
)
from app.use_cases.repositories.ports.worktrees import RepositoryStore
from app.use_cases.repositories.shared.commands import RegisterRepository
from app.use_cases.repositories.synchronization.scheduling import (
    ScheduleRepositorySync,
)
from app.use_cases.repositories.synchronization.worktree import (
    RefreshRepository,
)
from app.use_cases.shared.ports.images import IconImages
from app.use_cases.shared.validation.values import is_valid_object


class RegisterGitRepository:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        icon_repository: IconStore,
        images: IconImages,
        refresh_repository: RefreshRepository,
        repo_repository: RepositoryStore,
        repository_restrictions: RepositoryRestrictions,
        schedule_repository_sync: ScheduleRepositorySync,
        user_repository: UserStore,
        verify_repository_credentials: VerifyRepositoryCredentials,
    ) -> None:
        self.identity = identity
        self.icon_repository = icon_repository
        self.images = images
        self.refresh_repository = refresh_repository
        self.repo_repository = repo_repository
        self.repository_restrictions = repository_restrictions
        self.schedule_repository_sync = schedule_repository_sync
        self.user_repository = user_repository
        self.verify_repository_credentials = verify_repository_credentials

    def execute(self, data: RegisterRepository, is_api: bool = False) -> Repo:
        if is_api:
            owner = self.user_repository.get_owner()
            is_valid_object(owner, NotFoundEntity.USER)
            creator_uuid = owner.uuid
        else:
            self.identity.authorization.check_access([AgentType.USER])
            creator_uuid = self.identity.current_agent.uuid
        self.repository_restrictions.is_valid_repo_url(data)
        self.repository_restrictions.is_valid_platform(data)
        self.repository_restrictions.is_valid_private_repository(data)
        self.repo_repository.is_unique_url(data.repository_url)
        now = datetime.now(UTC)
        repo = Repo(
            creator_uuid=creator_uuid,
            platform=data.platform,
            repository_url=data.repository_url,
            is_public_repository=data.is_public_repository,
            create_datetime=now,
            last_update_datetime=now,
        )
        if not data.is_public_repository:
            self.verify_repository_credentials.execute(repo, data.credentials)
            if not is_api:
                self.identity.authorization.check_repo_access(repo)
        repo.icon_uuid = self.icon_repository.stage_image(
            self.images.generate(repo.repository_url)
        ).uuid
        repo = self.repo_repository.create(repo)
        if is_api:
            return self.refresh_repository.execute(repo)
        self.schedule_repository_sync.execute(repo.uuid)
        return repo
