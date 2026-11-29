import asyncio
from dataclasses import replace
from pathlib import Path
from secrets import token_urlsafe
from unittest.mock import Mock

import pytest
from git import Actor
from git import Repo as GitRepository

from app.entities.devices.firmware_contract import StaticRepoFileName
from app.entities.identity.enums import UserRole
from app.entities.instances.settings import InstanceSettings
from app.entities.operations.enums import (
    OperationTaskStatus,
    OperationTaskType,
)
from app.entities.repositories.credentials import GitCredentials
from app.entities.repositories.enums import (
    CredentialStatus,
    GitPlatform,
    RepoStatus,
)
from app.entities.repositories.repository import Repo
from app.entities.shared.error_codes import ErrorCode
from app.frameworks.background.jobs import BackgroundJobs
from app.frameworks.settings.environment import runtime, settings
from app.interface_adapters.outbound.git.hosting import GitPlatformClients
from app.use_cases.repositories.catalog.registration import (
    RegisterGitRepository,
)
from app.use_cases.repositories.credentials.management import (
    ReadRepositoryCredentials,
    SaveRepositoryCredentials,
)
from app.use_cases.repositories.ports.platform import GitProjectClient
from app.use_cases.repositories.shared.commands import RegisterRepository
from app.use_cases.repositories.synchronization.scheduling import (
    ScheduleRepositoryFleetSync,
    ScheduleRepositorySync,
)
from app.use_cases.shared.errors import NoAccessError
from tests.integration.conftest import IsolatedData


@pytest.fixture
def repo_size_limit(monkeypatch: pytest.MonkeyPatch) -> InstanceSettings:
    instance = replace(runtime.get(), pu_instance_repo_max_size=1)
    monkeypatch.setattr(runtime, "get", Mock(return_value=instance))
    return instance


@pytest.fixture
def git_projects(tmp_path: Path) -> tuple[Mock, Mock]:
    small, large = tmp_path / "small", tmp_path / "large"
    author = Actor("Integration fixture", "fixture@example.test")
    manifest = Path("tests/api_e2e/data/unit_manifest/base_io.yml")
    with GitRepository.init(small, initial_branch="main") as git:
        (small / StaticRepoFileName.UNIT_MANIFEST).write_bytes(
            manifest.read_bytes()
        )
        git.index.add([StaticRepoFileName.UNIT_MANIFEST])
        git.index.commit("Initial manifest", author=author, committer=author)
    with GitRepository.clone_from(small, large) as git:
        payload = large / "payload.bin"
        payload.write_bytes(bytes(2**20))
        git.index.add([payload.name])
        git.index.commit("Large payload", author=author, committer=author)

    small_remote = Mock(spec=GitProjectClient)
    large_remote = Mock(spec=GitProjectClient)
    for path, remote in ((small, small_remote), (large, large_remote)):
        remote.get_cloning_url.return_value = path.as_uri()
        remote.get_repo_size.return_value = 0
        remote.get_releases.return_value = {}
    return small_remote, large_remote


def test_bulk_git_sync_requires_an_admin(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    dispatch = Mock()
    monkeypatch.setattr(BackgroundJobs, "schedule", dispatch)
    with data.composition.open(data.token(data.user())) as scope:
        with pytest.raises(NoAccessError) as rejected:
            scope.resolve(ScheduleRepositoryFleetSync).execute()
        assert rejected.value.error_code == ErrorCode.ACCESS_ROLE_NOT_ALLOWED
        assert scope.operation_task_repository.get_all_count() == 0
    dispatch.assert_not_called()


@pytest.mark.usefixtures("repo_size_limit")
def test_bulk_git_sync_keeps_successful_repos_and_records_both_size_failures(
    data: IsolatedData,
    git_projects: tuple[Mock, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    creator = data.user(UserRole.ADMIN)
    healthy = data.repository(creator)
    oversized = data.repository(creator)
    refused = data.repository(creator)
    cache = Path(settings.pu_save_repo_path)
    remote, large_remote = git_projects
    refused_remote = Mock(spec=GitProjectClient)
    refused_remote.get_repo_size.return_value = 2**20 + 1
    remotes = {
        healthy.uuid: remote,
        oversized.uuid: large_remote,
        refused.uuid: refused_remote,
    }
    monkeypatch.setattr(
        GitPlatformClients,
        "client",
        Mock(side_effect=lambda repo, _credentials: remotes[repo.uuid]),
    )
    dispatch = Mock()
    monkeypatch.setattr(BackgroundJobs, "schedule", dispatch)

    with data.composition.open(data.token(creator)) as scope:
        task = scope.resolve(ScheduleRepositoryFleetSync).execute()
        assert task.task_type == OperationTaskType.UPDATE_ALL_REPOS
        assert task.status == OperationTaskStatus.RUNNING
    dispatch.assert_called_once()
    task_uuid, job = dispatch.call_args.args
    assert task_uuid == task.uuid
    asyncio.run(BackgroundJobs(data.composition).execute(task_uuid, job))

    with data.composition.open() as scope:
        finished = scope.operation_task_repository.get(task_uuid)
        assert finished is not None
        assert finished.status == OperationTaskStatus.SUCCESS
        assert finished.result == "Synced 1 of 3 repos, failed 2, skipped 0"
        assert finished.finish_datetime is not None
        updated = scope.repo_repository.get(healthy.uuid)
        assert updated is not None
        assert updated.sync_status == RepoStatus.UPDATED
        assert updated.front_unit_yml_search is not None
        assert updated.front_unit_yml_search["platforms"] == ["linux"]
        assert (cache / str(healthy.uuid) / ".git").is_dir()
        for repo in (oversized, refused):
            failed = scope.repo_repository.get(repo.uuid)
            assert failed is not None
            assert failed.sync_status == RepoStatus.ERROR
            assert failed.sync_error is not None
            assert (
                ErrorCode.console(ErrorCode.GIT_REPO_TOO_LARGE)
                in failed.sync_error
            )
            assert not (cache / str(repo.uuid)).exists()
    large_remote.get_cloning_url.assert_called_once()
    refused_remote.get_cloning_url.assert_not_called()


def test_single_git_sync_recovers_after_raising_the_local_size_limit(
    data: IsolatedData,
    git_projects: tuple[Mock, Mock],
    repo_size_limit: InstanceSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    viewer = data.user()
    repo = data.repository(viewer)
    cache = Path(settings.pu_save_repo_path) / str(repo.uuid)
    _, large_remote = git_projects
    monkeypatch.setattr(
        GitPlatformClients, "client", Mock(return_value=large_remote)
    )
    dispatch = Mock()
    monkeypatch.setattr(BackgroundJobs, "schedule", dispatch)
    jobs = BackgroundJobs(data.composition)
    token = data.token(viewer)

    with data.composition.open(token) as scope:
        task = scope.resolve(ScheduleRepositorySync).execute(repo.uuid)
        assert task.task_type == OperationTaskType.UPDATE_REPO
        assert task.creator_uuid == viewer.uuid
        assert task.status == OperationTaskStatus.RUNNING
        assert task.finish_datetime is None
    task_uuid, job = dispatch.call_args.args
    assert task_uuid == task.uuid
    asyncio.run(jobs.execute(task_uuid, job))
    with data.composition.open() as scope:
        finished = scope.operation_task_repository.get(task_uuid)
        assert finished is not None
        assert finished.status == OperationTaskStatus.ERROR
        assert finished.finish_datetime is not None
        assert finished.result is not None
        assert (
            ErrorCode.console(ErrorCode.GIT_REPO_TOO_LARGE) in finished.result
        )
    assert not cache.exists()

    repo_size_limit.pu_instance_repo_max_size = 2
    with data.composition.open(token) as scope:
        retry = scope.resolve(ScheduleRepositorySync).execute(repo.uuid)
    task_uuid, job = dispatch.call_args.args
    assert task_uuid == retry.uuid
    asyncio.run(jobs.execute(task_uuid, job))
    with data.composition.open() as scope:
        finished = scope.operation_task_repository.get(retry.uuid)
        assert finished is not None
        assert finished.status == OperationTaskStatus.SUCCESS
        assert finished.result == "Repo updated"
        assert finished.finish_datetime is not None
        recovered = scope.repo_repository.get(repo.uuid)
        assert recovered is not None
        assert recovered.sync_status == RepoStatus.UPDATED
        assert recovered.sync_error is None
    assert (cache / ".git").is_dir()


def test_private_repo_credentials_are_validated_and_stored_per_user(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    creator_token, collaborator_token, outsider_token = (
        data.token(data.user()) for _ in range(3)
    )
    first = GitCredentials(username="first", pat_token=token_urlsafe())
    second = GitCredentials(username="second", pat_token=token_urlsafe())
    invalid = replace(first, pat_token=token_urlsafe())
    dispatch = Mock()
    monkeypatch.setattr(BackgroundJobs, "schedule", dispatch)

    def client(_repo: Repo, credentials: GitCredentials | None) -> Mock:
        remote = Mock(spec=GitProjectClient)
        remote.is_valid_token.return_value = credentials in (first, second)
        return remote

    monkeypatch.setattr(GitPlatformClients, "client", Mock(side_effect=client))
    with data.composition.open(creator_token) as scope:
        repo = scope.resolve(RegisterGitRepository).execute(
            RegisterRepository(
                platform=GitPlatform.GITLAB,
                repository_url="https://gitlab.example.test/private/project.git",
                is_public_repository=False,
                credentials=first,
            )
        )
    with data.composition.open(outsider_token) as scope:
        assert (
            scope.resolve(ReadRepositoryCredentials).execute(repo.uuid) is None
        )
        with pytest.raises(NoAccessError) as rejected:
            scope.resolve(ScheduleRepositorySync).execute(repo.uuid)
        assert (
            rejected.value.error_code
            == ErrorCode.ACCESS_NO_PLATFORM_CREDENTIALS
        )
    dispatch.assert_called_once()
    with data.composition.open(collaborator_token) as scope:
        scope.resolve(SaveRepositoryCredentials).execute(repo.uuid, second)
    with data.composition.open(creator_token) as scope:
        scope.resolve(SaveRepositoryCredentials).execute(repo.uuid, invalid)
        current = scope.resolve(ReadRepositoryCredentials).execute(repo.uuid)
        assert current is not None
        assert (current.credentials, current.status) == (
            invalid,
            CredentialStatus.ERROR,
        )
        with pytest.raises(NoAccessError) as rejected:
            scope.resolve(ScheduleRepositorySync).execute(repo.uuid)
        assert (
            rejected.value.error_code
            == ErrorCode.ACCESS_PLATFORM_CREDENTIALS_STATUS
        )
    with data.composition.open(collaborator_token) as scope:
        current = scope.resolve(ReadRepositoryCredentials).execute(repo.uuid)
        assert current is not None
        assert (current.credentials, current.status) == (
            second,
            CredentialStatus.VALID,
        )
    with data.composition.open(creator_token) as scope:
        scope.resolve(SaveRepositoryCredentials).execute(repo.uuid, first)
    with data.composition.open(creator_token) as scope:
        current = scope.resolve(ReadRepositoryCredentials).execute(repo.uuid)
        assert current is not None
        assert (current.credentials, current.status) == (
            first,
            CredentialStatus.VALID,
        )
