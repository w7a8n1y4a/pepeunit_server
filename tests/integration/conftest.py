import uuid as uuid_pkg
from base64 import b64encode
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey
from redis import Redis

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.devices.unit import Unit
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.agent import AgentUser
from app.entities.identity.enums import UserRole
from app.entities.identity.user import User
from app.entities.repositories.enums import GitPlatform
from app.entities.repositories.repository import Repo
from app.entities.shared.enums import VisibilityLevel
from app.frameworks.composition.application import ApplicationComposition
from app.frameworks.settings.environment import postgres, runtime, settings
from app.interface_adapters.outbound.documents.images.icon import IconImage
from app.interface_adapters.outbound.postgres.identity.users import (
    UserRepository,
)
from app.use_cases.identity.accounts.registration import RegisterUser
from tests.integration.bootstrap import IsolatedInstance


class IsolatedData:
    def __init__(self, composition: ApplicationComposition) -> None:
        self.composition = composition

    def user(
        self,
        role: UserRole = UserRole.USER,
        key: MLDSA87PrivateKey | None = None,
    ) -> User:
        public_key = (key or MLDSA87PrivateKey.generate()).public_key()
        with self.composition.open() as scope:
            user = scope.resolve(RegisterUser).execute(
                b64encode(public_key.public_bytes_raw()).decode("ascii")
            )
            if role != user.role:
                user.role = role
                return UserRepository(scope.db).update(user.uuid, user)
            return user

    def token(self, user: User) -> str:
        return self.composition.processes.tokens.issue(
            AgentUser.from_user(user)
        )

    def repository(self, creator: User) -> Repo:
        timestamp = datetime.now(UTC)
        url = f"https://example.test/{uuid_pkg.uuid4()}.git"
        with self.composition.open() as scope:
            icon = scope.icon_repository.stage_image(IconImage().generate(url))
            return scope.repo_repository.create(
                Repo(
                    icon_uuid=icon.uuid,
                    repository_url=url,
                    platform=GitPlatform.GITLAB,
                    is_public_repository=True,
                    creator_uuid=creator.uuid,
                    create_datetime=timestamp,
                    last_update_datetime=timestamp,
                )
            )

    def unit(
        self,
        creator: User,
        repo: Repo,
        name: str,
        *,
        visibility: VisibilityLevel = VisibilityLevel.PRIVATE,
        automatic: bool = False,
        only_tags: bool = False,
        commit: str | None = None,
    ) -> Unit:
        timestamp = datetime.now(UTC)
        with self.composition.open() as scope:
            icon = scope.icon_repository.stage_image(
                IconImage().generate(name)
            )
            return scope.unit_repository.create(
                Unit(
                    icon_uuid=icon.uuid,
                    creator_uuid=creator.uuid,
                    repo_uuid=repo.uuid,
                    name=name,
                    target_branch="main",
                    create_datetime=timestamp,
                    last_update_datetime=timestamp,
                    visibility_level=visibility,
                    is_auto_update_unit=automatic,
                    is_only_tag_update=only_tags,
                    target_commit=commit,
                )
            )

    def output(self, unit: Unit, name: str) -> UnitIO:
        timestamp = datetime.now(UTC)
        with self.composition.open() as scope:
            return scope.unit_io_repository.create(
                UnitIO(
                    unit_uuid=unit.uuid,
                    creator_uuid=unit.creator_uuid,
                    visibility_level=unit.visibility_level,
                    topic_name=name,
                    type=UnitIOTypeEnum.OUTPUT,
                    create_datetime=timestamp,
                    last_update_datetime=timestamp,
                )
            )


@pytest.fixture(scope="session", autouse=True)
def migrated_services() -> None:
    IsolatedInstance.migrate_postgres()
    IsolatedInstance.migrate_clickhouse()


@pytest.fixture
def composition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[ApplicationComposition]:
    cache = tmp_path / "repos"
    cache.mkdir()
    monkeypatch.setattr(settings, "pu_save_repo_path", str(cache))
    runtime.invalidate()
    try:
        yield ApplicationComposition()
    finally:
        with postgres.engine.begin() as connection:
            connection.exec_driver_sql(
                "TRUNCATE users, repo, peers, operation_tasks, notifications CASCADE"
            )
        runtime.invalidate()


@pytest.fixture
def data(composition: ApplicationComposition) -> IsolatedData:
    return IsolatedData(composition)


@pytest.fixture
def redis() -> Iterator[Redis]:
    with Redis.from_url(settings.pu_redis_url) as client:
        yield client
