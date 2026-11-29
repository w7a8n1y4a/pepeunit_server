import logging
from collections.abc import Callable

from app.entities.repositories.enums import RepoStatus
from app.use_cases.repositories.ports.worktrees import (
    GitWorktrees,
    RepositoryStore,
)
from app.use_cases.repositories.synchronization.worktree import (
    RefreshRepository,
)


class SynchronizeRepositoryFleet:
    def __init__(
        self,
        *,
        git_repo_repository: GitWorktrees,
        refresh_repository: RefreshRepository,
        repo_repository: RepositoryStore,
        rollback: Callable[[], None],
    ) -> None:
        self.git_repo_repository = git_repo_repository
        self.refresh_repository = refresh_repository
        self.repo_repository = repo_repository
        self.rollback = rollback

    def execute(self, force: bool = False) -> str:
        logging.info("Run sync of all repos")
        local_repositories = set(self.git_repo_repository.get_local_repo())
        repo_uuids = [repo.uuid for repo in self.repo_repository.get_all()]
        synced = failed = skipped = 0
        for repo_uuid in repo_uuids:
            if not force and str(repo_uuid) in local_repositories:
                skipped += 1
                continue
            try:
                repo = self.repo_repository.get(repo_uuid)
                if repo is None:
                    skipped += 1
                    continue
                result = self.refresh_repository.execute(repo)
            except Exception:
                self.rollback()
                logging.exception("Failed to sync repo %s", repo_uuid)
                failed += 1
                continue
            if result.sync_status == RepoStatus.ERROR:
                failed += 1
            else:
                synced += 1
        summary = f"Synced {synced} of {len(repo_uuids)} repos, failed {failed}, skipped {skipped}"
        logging.info(summary)
        return summary
