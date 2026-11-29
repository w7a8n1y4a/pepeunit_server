from collections.abc import MutableMapping

from app.entities.identity.enums import AgentType
from app.use_cases.devices.ports.unit_storage import (
    LinkStore,
    UnitIOStore,
    UnitStore,
)
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.instances.monitoring.cache_key import CacheKey
from app.use_cases.instances.shared.metrics import InstanceMetrics
from app.use_cases.repositories.ports.worktrees import RepositoryStore
from app.use_cases.shared.queries.filters import RepoQuery


class ReadInstanceMetrics:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        cache: MutableMapping[CacheKey, InstanceMetrics],
        link_repository: LinkStore,
        repo_repository: RepositoryStore,
        unit_io_repository: UnitIOStore,
        unit_repository: UnitStore,
        user_repository: UserStore,
    ) -> None:
        self.identity = identity
        self.cache = cache
        self.link_repository = link_repository
        self.repo_repository = repo_repository
        self.unit_io_repository = unit_io_repository
        self.unit_repository = unit_repository
        self.user_repository = user_repository

    def execute(
        self, is_api: bool = True, public_only: bool = False
    ) -> InstanceMetrics:
        if is_api:
            self.identity.authorization.check_access(
                [AgentType.BOT, AgentType.USER, AgentType.UNIT]
            )
        cache_key = (
            CacheKey.INSTANCE_METRICS_PUBLIC
            if public_only
            else CacheKey.INSTANCE_METRICS
        )
        if cache_key in self.cache:
            return self.cache[cache_key]
        if public_only:
            metrics = InstanceMetrics(
                user_count=self.user_repository.get_all_count(),
                repo_count=self.repo_repository.list(
                    RepoQuery(is_public_repository=True, limit=0)
                )[0],
                unit_count=self.unit_repository.get_public_count(),
                unit_io_count=self.unit_io_repository.get_public_count(),
                link_count=self.link_repository.get_public_count(),
            )
        else:
            metrics = InstanceMetrics(
                user_count=self.user_repository.get_all_count(),
                repo_count=self.repo_repository.get_all_count(),
                unit_count=self.unit_repository.get_all_count(),
                unit_io_count=self.unit_io_repository.get_all_count(),
                link_count=self.link_repository.get_all_count(),
            )
        self.cache[cache_key] = metrics
        return metrics
