import uuid as uuid_pkg

from fastapi import APIRouter, Depends, status

from app.entities.repositories.credentials import GitCredentials
from app.interface_adapters.inbound.http.dependencies import (
    HttpUseCase,
    instance_configuration,
)
from app.interface_adapters.inbound.http.schemas.repositories.repositories import (
    CommitFilter,
    CommitsResult,
    Credentials,
    OneRepoCredentials,
    PlatformRead,
    RepoCreate,
    RepoFilter,
    RepoRead,
    ReposResult,
)
from app.use_cases.repositories.catalog.deletion import RemoveRepository
from app.use_cases.repositories.catalog.details import RepositoryDetailsReader
from app.use_cases.repositories.catalog.queries import (
    DescribeRepository,
    ListRepositories,
)
from app.use_cases.repositories.catalog.registration import (
    RegisterGitRepository,
)
from app.use_cases.repositories.catalog.versions import (
    ListFirmwarePlatforms,
    ListRepositoryCommits,
)
from app.use_cases.repositories.credentials.management import (
    ReadRepositoryCredentials,
    SaveRepositoryCredentials,
)
from app.use_cases.repositories.shared.commands import RegisterRepository
from app.use_cases.repositories.synchronization.scheduling import (
    ScheduleRepositoryFleetSync,
    ScheduleRepositorySync,
)
from app.use_cases.shared.ports.configuration import InstanceConfiguration

router = APIRouter()


@router.post("", response_model=RepoRead, status_code=status.HTTP_201_CREATED)
def create(
    data: RepoCreate,
    register_git_repository: RegisterGitRepository = Depends(
        HttpUseCase(RegisterGitRepository)
    ),
    repository_details_reader: RepositoryDetailsReader = Depends(
        HttpUseCase(RepositoryDetailsReader)
    ),
):
    repo = register_git_repository.execute(
        RegisterRepository(
            platform=data.platform,
            repository_url=data.repository_url,
            is_public_repository=data.is_public_repository,
            credentials=GitCredentials(
                data.credentials.username, data.credentials.pat_token
            )
            if data.credentials is not None
            else None,
        )
    )
    return RepoRead.from_details(repository_details_reader.describe(repo, 0))


@router.get("/{uuid}", response_model=RepoRead)
def get(
    uuid: uuid_pkg.UUID,
    describe_repository: DescribeRepository = Depends(
        HttpUseCase(DescribeRepository)
    ),
):
    return RepoRead.from_details(describe_repository.execute(uuid))


@router.get("/branch_commits/{uuid}", response_model=CommitsResult)
def get_branch_commits(
    uuid: uuid_pkg.UUID,
    filters: CommitFilter = Depends(CommitFilter),
    list_repository_commits: ListRepositoryCommits = Depends(
        HttpUseCase(ListRepositoryCommits)
    ),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    return list_repository_commits.execute(
        uuid,
        filters.to_query(configuration.get().pu_instance_max_pagination_size),
    )


@router.get("/available_platforms/{uuid}", response_model=list[PlatformRead])
def get_available_platforms(
    uuid: uuid_pkg.UUID,
    target_commit: str | None = None,
    target_tag: str | None = None,
    branch: str | None = None,
    list_firmware_platforms: ListFirmwarePlatforms = Depends(
        HttpUseCase(ListFirmwarePlatforms)
    ),
):
    return [
        PlatformRead(name=platform[0], link=platform[1])
        for platform in list_firmware_platforms.execute(
            uuid, target_commit, target_tag, branch
        )
    ]


@router.patch(
    "/set_credentials/{uuid}", status_code=status.HTTP_204_NO_CONTENT
)
def set_credentials(
    uuid: uuid_pkg.UUID,
    data: Credentials,
    save_repository_credentials: SaveRepositoryCredentials = Depends(
        HttpUseCase(SaveRepositoryCredentials)
    ),
):
    return save_repository_credentials.execute(
        uuid, GitCredentials(data.username, data.pat_token)
    )


@router.get(
    "/get_credentials/{uuid}", response_model=OneRepoCredentials | None
)
def get_credentials(
    uuid: uuid_pkg.UUID,
    read_repository_credentials: ReadRepositoryCredentials = Depends(
        HttpUseCase(ReadRepositoryCredentials)
    ),
):
    return read_repository_credentials.execute(uuid)


@router.patch(
    "/update_local_repository/{uuid}", status_code=status.HTTP_204_NO_CONTENT
)
def update_local_repository(
    uuid: uuid_pkg.UUID,
    schedule_repository_sync: ScheduleRepositorySync = Depends(
        HttpUseCase(ScheduleRepositorySync)
    ),
):
    schedule_repository_sync.execute(uuid)


@router.patch("/update_all", status_code=status.HTTP_204_NO_CONTENT)
def update_all_repos(
    schedule_repository_fleet_sync: ScheduleRepositoryFleetSync = Depends(
        HttpUseCase(ScheduleRepositoryFleetSync)
    ),
):
    schedule_repository_fleet_sync.execute()


@router.get("", response_model=ReposResult)
def get_repos(
    filters: RepoFilter = Depends(RepoFilter),
    list_repositories: ListRepositories = Depends(
        HttpUseCase(ListRepositories)
    ),
    repository_details_reader: RepositoryDetailsReader = Depends(
        HttpUseCase(RepositoryDetailsReader)
    ),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    count, repos = list_repositories.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )
    return ReposResult(
        count=count,
        repos=[
            RepoRead.from_details(
                repository_details_reader.describe(repo, child_unit_count)
            )
            for repo, child_unit_count in repos
        ],
    )


@router.delete("/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def delete(
    uuid: uuid_pkg.UUID,
    remove_repository: RemoveRepository = Depends(
        HttpUseCase(RemoveRepository)
    ),
):
    return remove_repository.execute(uuid)
