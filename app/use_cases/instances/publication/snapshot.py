import logging

from app.entities.repositories.enums import GitPlatform
from app.entities.repositories.repository import Repo
from app.entities.shared.enums import OrderByText
from app.use_cases.federation.ports.collection import InstanceSnapshots
from app.use_cases.federation.shared.results import (
    InstanceCacheSnapshot,
    PublicRepository,
)
from app.use_cases.instances.publication.state import BuildPublishedInstance
from app.use_cases.instances.shared.results import PublishedInstance
from app.use_cases.repositories.ports.worktrees import RepositoryStore
from app.use_cases.shared.queries.filters import RepoQuery


class PublishInstance:
    def __init__(
        self,
        *,
        build_published_instance: BuildPublishedInstance,
        instance_cache_repository: InstanceSnapshots,
        repo_repository: RepositoryStore,
    ) -> None:
        self.build_published_instance = build_published_instance
        self.instance_cache_repository = instance_cache_repository
        self.repo_repository = repo_repository

    def execute(self) -> None:
        _, repos = self.repo_repository.list(
            RepoQuery(
                is_public_repository=True,
                order_by_create_date=None,
                order_by_last_update=None,
                order_by_repository_url=OrderByText.asc,
            )
        )
        public_repos = []
        for repo, _child_unit_count in repos:
            try:
                public_repos.append(self.mapper_repo_to_public_repo(repo))
            except ValueError as error:
                logging.warning(
                    "Skip repo %s in instance cache: %s", repo.uuid, error
                )
        self.instance_cache_repository.update(
            InstanceCacheSnapshot(
                current=self.build_published_instance.execute(),
                repos=tuple(public_repos),
            )
        )

    @staticmethod
    def mapper_repo_to_public_repo(repo: Repo) -> PublicRepository:
        return PublicRepository(
            url=repo.repository_url, platform=GitPlatform(repo.platform)
        )


class ReadPublishedInstance:
    def __init__(
        self, *, instance_cache_repository: InstanceSnapshots
    ) -> None:
        self.instance_cache_repository = instance_cache_repository

    def execute(self) -> PublishedInstance:
        return self.instance_cache_repository.get().current
