import json
import uuid as uuid_pkg
from dataclasses import asdict
from datetime import UTC, datetime

from app.entities.devices.firmware_contract import StaticRepoFileName
from app.entities.repositories.enums import RepoStatus
from app.entities.repositories.repository import Repo
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.manifest.reading import ParseRepositoryManifest
from app.use_cases.repositories.credentials.platform import (
    ResolveRepositoryClient,
)
from app.use_cases.repositories.ports.worktrees import (
    GitWorktrees,
    RepositoryStore,
)
from app.use_cases.shared.errors import (
    ApplicationError,
    GitRepoError,
    RepoError,
)
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.utc import UtcInstant
from app.use_cases.shared.validation.values import is_valid_object


class RefreshRepository:
    def __init__(
        self,
        *,
        git_repo_repository: GitWorktrees,
        parse_repository_manifest: ParseRepositoryManifest,
        repo_repository: RepositoryStore,
        resolve_repository_client: ResolveRepositoryClient,
        runtime: InstanceConfiguration,
    ) -> None:
        self.git_repo_repository = git_repo_repository
        self.parse_repository_manifest = parse_repository_manifest
        self.repo_repository = repo_repository
        self.resolve_repository_client = resolve_repository_client
        self.runtime = runtime

    def execute(self, repo: Repo) -> Repo:
        self.is_sync_available(repo)
        repo.start_sync(datetime.now(UTC))
        repo = self.repo_repository.update(repo.uuid, repo)
        try:
            project = self.resolve_repository_client.execute(repo)
            self.is_valid_repo_size(project.get_repo_size())
            self.git_repo_repository.sync(repo, project.get_cloning_url())
            releases = project.get_releases()
            repo.releases_data = json.dumps(releases) if releases else None
            repository_size = self.git_repo_repository.local_repository_size(
                repo
            )
            try:
                self.is_valid_repo_size(repository_size)
            except GitRepoError:
                self.git_repo_repository.delete_repo(repo)
                raise
            repo.local_repository_size = repository_size
            self.refresh_front_unit_yml(repo)
            repo.finish_sync()
        except ApplicationError as error:
            repo.finish_sync(error.message)
        return self.repo_repository.update(repo.uuid, repo)

    def refresh_front_unit_yml(self, repo: Repo) -> None:
        repo.is_have_front_unit_yml = False
        repo.front_unit_yml_search = None
        front_commit = self.git_repo_repository.get_front_commit(repo)
        if front_commit is None:
            return
        try:
            content = self.git_repo_repository.get_file_bytes(
                repo, front_commit, StaticRepoFileName.UNIT_MANIFEST.value
            )
        except GitRepoError as error:
            if error.error_code == ErrorCode.GIT_REPO_FILE_NOT_FOUND:
                return
            raise
        repo.is_have_front_unit_yml = True
        manifest, _ = self.parse_repository_manifest.execute(content)
        repo.front_unit_yml_search = asdict(manifest.search)

    def is_sync_available(self, repo: Repo) -> None:
        if (
            repo.sync_status == RepoStatus.PROCESSING
            and repo.sync_last_datetime
        ):
            sync_started_at = UtcInstant.aware(repo.sync_last_datetime)
            delta = (datetime.now(UTC) - sync_started_at).total_seconds()
            if delta <= self.runtime.get().pu_instance_repo_min_interval_sync:
                msg = f"Sync is not available, last sync was {delta} s ago, but it should have taken at least {self.runtime.get().pu_instance_repo_min_interval_sync} s"
                raise RepoError(msg, code=ErrorCode.REPO_SYNC_TOO_SOON)

    def is_valid_repo_size(self, repo_size: int) -> None:
        if (
            repo_size < 0
            or repo_size > self.runtime.get().pu_instance_repo_max_size * 2**20
        ):
            msg = f"No valid external repo size {round(repo_size / 2**20, 2)} MB, max {self.runtime.get().pu_instance_repo_max_size} MB"
            raise GitRepoError(msg, code=ErrorCode.GIT_REPO_TOO_LARGE)


class RunRepositorySync:
    def __init__(
        self,
        *,
        refresh_repository: RefreshRepository,
        repo_repository: RepositoryStore,
    ) -> None:
        self.refresh_repository = refresh_repository
        self.repo_repository = repo_repository

    def execute(self, uuid: uuid_pkg.UUID) -> str:
        repo = self.repo_repository.get(uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        repo = self.refresh_repository.execute(repo)
        if repo.sync_status == RepoStatus.ERROR:
            msg = repo.sync_error or "Repo sync failed"
            raise RepoError(msg, code=ErrorCode.REPO_SYNC_FAILED)
        return "Repo updated"
