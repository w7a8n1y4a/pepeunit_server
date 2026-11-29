from collections.abc import Callable

from app.frameworks.settings.environment import runtime
from app.interface_adapters.outbound.documents.images.icon import IconImage
from app.use_cases.devices.manifest.reading import ParseRepositoryManifest
from app.use_cases.operations.tasks.scheduling import StartOperation
from app.use_cases.repositories.catalog.deletion import RemoveRepository
from app.use_cases.repositories.catalog.details import RepositoryDetailsReader
from app.use_cases.repositories.catalog.queries import (
    DescribeRepository,
    ListRepositories,
    ReadRepository,
)
from app.use_cases.repositories.catalog.registration import (
    RegisterGitRepository,
)
from app.use_cases.repositories.catalog.validation import (
    RepositoryRestrictions,
)
from app.use_cases.repositories.catalog.versions import (
    ListFirmwarePlatforms,
    ListRepositoryCommits,
)
from app.use_cases.repositories.credentials.management import (
    ReadRepositoryCredentials,
    SaveRepositoryCredentials,
    VerifyRepositoryCredentials,
)
from app.use_cases.repositories.credentials.platform import (
    ResolveRepositoryClient,
)
from app.use_cases.repositories.synchronization.fleet import (
    SynchronizeRepositoryFleet,
)
from app.use_cases.repositories.synchronization.scheduling import (
    ScheduleRepositoryFleetSync,
    ScheduleRepositorySync,
)
from app.use_cases.repositories.synchronization.worktree import (
    RefreshRepository,
    RunRepositorySync,
)


class RepositoriesComposition:
    def repositories_factories(self) -> dict[type, Callable[[], object]]:
        return {
            RegisterGitRepository: self.make_register_git_repository,
            ReadRepository: self.make_read_repository,
            DescribeRepository: self.make_describe_repository,
            ListRepositories: self.make_list_repositories,
            ListRepositoryCommits: self.make_list_repository_commits,
            ListFirmwarePlatforms: self.make_list_firmware_platforms,
            RepositoryDetailsReader: self.make_repository_details_reader,
            RemoveRepository: self.make_remove_repository,
            RepositoryRestrictions: self.make_repository_restrictions,
            ReadRepositoryCredentials: self.make_read_repository_credentials,
            SaveRepositoryCredentials: self.make_save_repository_credentials,
            VerifyRepositoryCredentials: self.make_verify_repository_credentials,
            ResolveRepositoryClient: self.make_resolve_repository_client,
            RefreshRepository: self.make_refresh_repository,
            RunRepositorySync: self.make_run_repository_sync,
            ScheduleRepositorySync: self.make_schedule_repository_sync,
            ScheduleRepositoryFleetSync: self.make_schedule_repository_fleet_sync,
            SynchronizeRepositoryFleet: self.make_synchronize_repository_fleet,
        }

    def make_register_git_repository(self) -> RegisterGitRepository:
        return RegisterGitRepository(
            identity=self.identity,
            icon_repository=self.icon_repository,
            images=IconImage(),
            refresh_repository=self.resolve(RefreshRepository),
            repo_repository=self.repo_repository,
            repository_restrictions=self.resolve(RepositoryRestrictions),
            schedule_repository_sync=self.resolve(ScheduleRepositorySync),
            user_repository=self.user_repository,
            verify_repository_credentials=self.resolve(
                VerifyRepositoryCredentials
            ),
        )

    def make_read_repository(self) -> ReadRepository:
        return ReadRepository(
            identity=self.identity, repo_repository=self.repo_repository
        )

    def make_describe_repository(self) -> DescribeRepository:
        return DescribeRepository(
            identity=self.identity,
            repo_repository=self.repo_repository,
            repository_details_reader=self.resolve(RepositoryDetailsReader),
        )

    def make_list_repositories(self) -> ListRepositories:
        return ListRepositories(
            identity=self.identity, repo_repository=self.repo_repository
        )

    def make_list_repository_commits(self) -> ListRepositoryCommits:
        return ListRepositoryCommits(
            identity=self.identity,
            git_repo_repository=self.git_repo_repository,
            repo_repository=self.repo_repository,
        )

    def make_list_firmware_platforms(self) -> ListFirmwarePlatforms:
        return ListFirmwarePlatforms(
            identity=self.identity,
            git_repo_repository=self.git_repo_repository,
            repo_repository=self.repo_repository,
        )

    def make_repository_details_reader(self) -> RepositoryDetailsReader:
        return RepositoryDetailsReader(
            local_git_repo_repository=self.local_git_repo_repository
        )

    def make_remove_repository(self) -> RemoveRepository:
        return RemoveRepository(
            identity=self.identity,
            git_repo_repository=self.git_repo_repository,
            repo_repository=self.repo_repository,
            unit_repository=self.unit_repository,
        )

    def make_repository_restrictions(self) -> RepositoryRestrictions:
        return RepositoryRestrictions(credential_vault=self.credentials)

    def make_read_repository_credentials(self) -> ReadRepositoryCredentials:
        return ReadRepositoryCredentials(
            identity=self.identity,
            credential_vault=self.credentials,
            repo_repository=self.repo_repository,
            repository_restrictions=self.resolve(RepositoryRestrictions),
        )

    def make_save_repository_credentials(self) -> SaveRepositoryCredentials:
        return SaveRepositoryCredentials(
            identity=self.identity,
            repo_repository=self.repo_repository,
            repository_restrictions=self.resolve(RepositoryRestrictions),
            verify_repository_credentials=self.resolve(
                VerifyRepositoryCredentials
            ),
        )

    def make_verify_repository_credentials(
        self,
    ) -> VerifyRepositoryCredentials:
        return VerifyRepositoryCredentials(
            identity=self.identity,
            credential_vault=self.credentials,
            resolve_repository_client=self.resolve(ResolveRepositoryClient),
        )

    def make_resolve_repository_client(self) -> ResolveRepositoryClient:
        return ResolveRepositoryClient(
            identity=self.identity,
            credential_vault=self.credentials,
            platforms=self.platforms,
            repository_restrictions=self.resolve(RepositoryRestrictions),
        )

    def make_refresh_repository(self) -> RefreshRepository:
        return RefreshRepository(
            git_repo_repository=self.git_repo_repository,
            parse_repository_manifest=self.resolve(ParseRepositoryManifest),
            repo_repository=self.repo_repository,
            resolve_repository_client=self.resolve(ResolveRepositoryClient),
            runtime=runtime,
        )

    def make_run_repository_sync(self) -> RunRepositorySync:
        return RunRepositorySync(
            refresh_repository=self.resolve(RefreshRepository),
            repo_repository=self.repo_repository,
        )

    def make_schedule_repository_sync(self) -> ScheduleRepositorySync:
        return ScheduleRepositorySync(
            identity=self.identity,
            read_repository=self.resolve(ReadRepository),
            start_operation=self.resolve(StartOperation),
            tokens=self.tokens,
        )

    def make_schedule_repository_fleet_sync(
        self,
    ) -> ScheduleRepositoryFleetSync:
        return ScheduleRepositoryFleetSync(
            identity=self.identity,
            start_operation=self.resolve(StartOperation),
        )

    def make_synchronize_repository_fleet(self) -> SynchronizeRepositoryFleet:
        return SynchronizeRepositoryFleet(
            git_repo_repository=self.git_repo_repository,
            refresh_repository=self.resolve(RefreshRepository),
            repo_repository=self.repo_repository,
            rollback=self.db.rollback,
        )
