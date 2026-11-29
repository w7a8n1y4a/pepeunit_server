import asyncio
import json
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from git import Actor
from git import Repo as GitRepository
from redis import Redis

from app.entities.devices.enums import UnitFirmwareUpdateStatus, UnitIOTypeEnum
from app.entities.devices.firmware_contract import (
    ReservedEnvVariableName,
    StaticRepoFileName,
)
from app.entities.devices.protocol import (
    BackendTopicCommandKey,
    ReservedInputBaseTopic,
)
from app.entities.devices.unit import Unit, UnitRevision
from app.entities.identity.enums import UserRole
from app.entities.identity.user import User
from app.entities.operations.enums import OperationTaskStatus
from app.entities.repositories.enums import GitPlatform
from app.entities.repositories.repository import Repo
from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.error_codes import ErrorCode
from app.frameworks.background.jobs import BackgroundJobs
from app.frameworks.settings.environment import settings
from app.interface_adapters.outbound.documents.images.icon import IconImage
from app.interface_adapters.outbound.mqtt.events import MessageProcessorStream
from app.use_cases.devices.environment.access import (
    ReadUnitEnvironment,
    ResetUnitEnvironment,
    SaveUnitEnvironment,
)
from app.use_cases.devices.firmware.batch import ScheduleFleetUpdate
from app.use_cases.devices.firmware.change import ChangeFirmware
from app.use_cases.devices.groups.management import CreateUnitGroup
from app.use_cases.devices.io.management import ChangeUnitIOSettings
from app.use_cases.devices.ports.messaging import MqttPublisher
from app.use_cases.devices.units.commands import ChangeUnitIO, NewUnit
from app.use_cases.devices.units.management import CreateUnit
from app.use_cases.identity.icons.images import ReadIcon
from app.use_cases.repositories.catalog.registration import (
    RegisterGitRepository,
)
from app.use_cases.repositories.shared.commands import RegisterRepository
from app.use_cases.shared.errors import (
    DataPipeError,
    GitRepoError,
    UnitError,
    UnitIOError,
    ValidationError,
)
from app.use_cases.shared.ports.documents import AsyncByteSource
from app.use_cases.telemetry.data_pipe.configuration import SaveDataPipeConfig
from tests.integration.conftest import IsolatedData


@dataclass(frozen=True)
class FirmwareHistory:
    user: User
    repo: Repo
    head: str
    tagged: str


@pytest.fixture
def history(data: IsolatedData, tmp_path: Path) -> FirmwareHistory:
    creator = data.user(UserRole.ADMIN)
    repo = data.repository(creator)
    template = Path("tests/api_e2e/data/unit_manifest/base_io.yml").read_text(
        encoding="utf-8"
    )
    author = Actor("Integration fixture", "fixture@example.test")
    source = tmp_path / "source"
    with GitRepository.init(source, initial_branch="main") as git:
        manifest = source / StaticRepoFileName.UNIT_MANIFEST
        manifest.write_text(
            template + "\noutput:\n  previous: {type: int}\n", encoding="utf-8"
        )
        git.index.add([manifest.name])
        tagged = git.index.commit("Tagged", author=author, committer=author)
        git.create_tag("1.0.0", tagged)
        manifest.write_text(
            template
            + "\noutput:\n  current: {type: int}\n  status: {type: string}\n",
            encoding="utf-8",
        )
        git.index.add([manifest.name])
        head = git.index.commit("Branch head", author=author, committer=author)
        cache = Path(settings.pu_save_repo_path)
        GitRepository.clone_from(source, cache / str(repo.uuid)).close()
        return FirmwareHistory(creator, repo, head.hexsha, tagged.hexsha)


@pytest.fixture
def pinned_unit(data: IsolatedData, history: FirmwareHistory) -> Unit:
    with data.composition.open(data.token(history.user)) as scope:
        return scope.resolve(CreateUnit).execute(
            NewUnit(
                repo_uuid=history.repo.uuid,
                visibility_level=VisibilityLevel.PRIVATE,
                name="pinned",
                target_branch="main",
                is_auto_update_unit=False,
                is_only_tag_update=False,
                target_commit=history.head,
            )
        )


def test_firmware_write_failure_rolls_back_the_version_environment_and_ios(
    data: IsolatedData,
    history: FirmwareHistory,
    pinned_unit: Unit,
    redis: Redis,
) -> None:
    conflict = data.unit(history.user, history.repo, "taken")
    mqtt = Mock(spec=MqttPublisher)
    data.composition.processes.mqtt = mqtt
    token = data.token(history.user)
    with data.composition.open(token) as scope:
        scope.resolve(SaveUnitEnvironment).execute(pinned_unit.uuid, "{}")
        stored = scope.unit_repository.get(pinned_unit.uuid)
        assert stored is not None
        assert stored.cipher_env_dict
        cipher_before = stored.cipher_env_dict
        ios_before = {
            node.uuid: node.topic_name
            for node in scope.unit_io_repository.list_for_unit(
                pinned_unit.uuid
            )
        }
    assert "current" in ios_before.values()
    stream = MessageProcessorStream.NAME.value
    reloads_before = redis.xlen(stream)

    with data.composition.open(token) as scope:
        with pytest.raises(UnitError) as error:
            scope.resolve(ChangeFirmware).execute(
                pinned_unit.uuid,
                UnitRevision(name=conflict.name, target_commit=history.tagged),
            )
        assert error.value.error_code == ErrorCode.UNIT_NAME_NOT_UNIQUE

    with data.composition.open(token) as scope:
        stored = scope.unit_repository.get(pinned_unit.uuid)
        assert stored is not None
        assert (stored.name, stored.target_commit, stored.cipher_env_dict) == (
            pinned_unit.name,
            history.head,
            cipher_before,
        )
        assert {
            node.uuid: node.topic_name
            for node in scope.unit_io_repository.list_for_unit(
                pinned_unit.uuid
            )
        } == ios_before
    assert redis.xlen(stream) == reloads_before
    mqtt.publish.assert_not_called()


def test_fleet_update_selects_branch_and_tag_and_continues_after_an_error(
    data: IsolatedData,
    history: FirmwareHistory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broken = data.unit(history.user, history.repo, "broken", automatic=True)
    with data.composition.open() as scope:
        broken.target_branch = "missing"
        scope.unit_repository.update(broken.uuid, broken)
    latest = data.unit(history.user, history.repo, "latest", automatic=True)
    tagged = data.unit(
        history.user, history.repo, "tagged", automatic=True, only_tags=True
    )
    mqtt = Mock(spec=MqttPublisher)
    data.composition.processes.mqtt = mqtt
    schedule = Mock()
    monkeypatch.setattr(BackgroundJobs, "schedule", schedule)

    with data.composition.open(data.token(history.user)) as scope:
        task = scope.resolve(ScheduleFleetUpdate).execute()
    task_uuid, job = schedule.call_args.args
    assert task_uuid == task.uuid
    asyncio.run(BackgroundJobs(data.composition).execute(task.uuid, job))

    with data.composition.open() as scope:
        finished = scope.operation_task_repository.get(task.uuid)
        assert finished is not None
        assert finished.status == OperationTaskStatus.SUCCESS
        assert finished.result == "Updated 2, failed 1"
        assert finished.finish_datetime is not None
        for unit, output in ((latest, "current"), (tagged, "previous")):
            current = scope.unit_repository.get(unit.uuid)
            assert current is not None
            assert (
                current.firmware_update_status
                == UnitFirmwareUpdateStatus.REQUEST_SENT
            )
            assert current.target_commit is None
            assert output in {
                node.topic_name
                for node in scope.unit_io_repository.list_for_unit(unit.uuid)
            }

    assert mqtt.publish.call_count == 2
    assert {
        call.args[1][BackendTopicCommandKey.COMMIT_VERSION]
        for call in mqtt.publish.call_args_list
    } == {history.head, history.tagged}


def test_environment_reset_rotates_the_stored_secret(
    data: IsolatedData, history: FirmwareHistory, pinned_unit: Unit
) -> None:
    token = data.token(history.user)
    secret_key = ReservedEnvVariableName.PU_SECRET_KEY
    with data.composition.open(token) as scope:
        save = scope.resolve(SaveUnitEnvironment)
        save.execute(pinned_unit.uuid, "{}")
        previous = scope.resolve(ReadUnitEnvironment).execute(pinned_unit.uuid)
        scope.resolve(ResetUnitEnvironment).execute(pinned_unit.uuid)
        save.execute(pinned_unit.uuid, "{}")
    with data.composition.open(token) as scope:
        current = scope.resolve(ReadUnitEnvironment).execute(pinned_unit.uuid)
        assert current[secret_key]
        assert current[secret_key] != previous[secret_key]


def test_firmware_change_repairs_a_legacy_environment_without_a_secret(
    data: IsolatedData, history: FirmwareHistory, pinned_unit: Unit
) -> None:
    token = data.token(history.user)
    data.composition.processes.mqtt = Mock(spec=MqttPublisher)
    secret = ReservedEnvVariableName.PU_SECRET_KEY
    domain = ReservedEnvVariableName.PU_DOMAIN
    commit = ReservedEnvVariableName.PU_COMMIT_VERSION
    with data.composition.open(token) as scope:
        scope.resolve(SaveUnitEnvironment).execute(pinned_unit.uuid, "{}")
        stored = scope.unit_repository.get(pinned_unit.uuid)
        assert stored is not None
        assert stored.cipher_env_dict is not None
        env = json.loads(scope.cipher.decrypt(stored.cipher_env_dict))
        del env[secret]
        env[domain] = "outdated.example.test"
        env["REMOVED_SETTING"] = "outdated"
        stored.cipher_env_dict = scope.cipher.encrypt(json.dumps(env))
        scope.unit_repository.update(stored.uuid, stored)

    with data.composition.open(token) as scope:
        changed = scope.resolve(ChangeFirmware).execute(
            pinned_unit.uuid, UnitRevision(target_commit=history.tagged)
        )
        assert changed.firmware_update_status == (
            UnitFirmwareUpdateStatus.REQUEST_SENT
        )
    with data.composition.open(token) as scope:
        stored = scope.unit_repository.get(pinned_unit.uuid)
        assert stored is not None
        assert stored.target_commit == history.tagged
        assert stored.cipher_env_dict is not None
        saved = json.loads(scope.cipher.decrypt(stored.cipher_env_dict))
        assert saved[secret]
        assert saved[domain] == settings.pu_domain
        assert "REMOVED_SETTING" not in saved
        assert commit not in saved
        current = scope.resolve(ReadUnitEnvironment).execute(pinned_unit.uuid)
        assert current[secret] == saved[secret]
        assert current[commit] == history.tagged


def test_firmware_change_rejects_a_commit_outside_the_requested_branch(
    data: IsolatedData, history: FirmwareHistory, pinned_unit: Unit
) -> None:
    mqtt = Mock(spec=MqttPublisher)
    data.composition.processes.mqtt = mqtt
    with data.composition.open(data.token(history.user)) as scope:
        with pytest.raises(GitRepoError) as rejected:
            scope.resolve(ChangeFirmware).execute(
                pinned_unit.uuid, UnitRevision(target_commit="0" * 40)
            )
        assert rejected.value.error_code == (
            ErrorCode.GIT_REPO_COMMIT_NOT_IN_BRANCH
        )

    with data.composition.open() as scope:
        stored = scope.unit_repository.get(pinned_unit.uuid)
        assert stored is not None
        assert stored.target_commit == history.head
    mqtt.publish.assert_not_called()


def test_io_settings_keep_rewrites_on_inputs_and_respect_unit_visibility(
    data: IsolatedData, history: FirmwareHistory, pinned_unit: Unit
) -> None:
    token = data.token(history.user)
    with data.composition.open(token) as scope:
        input_io = scope.unit_io_repository.get_by_topic(
            pinned_unit.uuid,
            UnitIOTypeEnum.INPUT,
            ReservedInputBaseTopic.UPDATE,
        )
        output_io = scope.unit_io_repository.get_by_topic(
            pinned_unit.uuid, UnitIOTypeEnum.OUTPUT, "current"
        )
        assert input_io is not None
        assert output_io is not None
        change = scope.resolve(ChangeUnitIOSettings)
        rewritable = ChangeUnitIO(is_rewritable_input=True, max_connections=3)
        asyncio.run(change.execute(input_io.uuid, rewritable))
        with pytest.raises(UnitIOError) as rejected:
            asyncio.run(change.execute(output_io.uuid, rewritable))
        assert rejected.value.error_code == ErrorCode.UNIT_IO_NOT_INPUT
        with pytest.raises(ValidationError) as rejected_visibility:
            asyncio.run(
                change.execute(
                    input_io.uuid,
                    ChangeUnitIO(
                        visibility_level=VisibilityLevel.PUBLIC,
                        max_connections=5,
                    ),
                )
            )
        assert rejected_visibility.value.error_code == (
            ErrorCode.UNIT_VISIBILITY_PARENT_BELOW_CHILD
        )
    with data.composition.open(token) as scope:
        stored_input = scope.unit_io_repository.get(input_io.uuid)
        stored_output = scope.unit_io_repository.get(output_io.uuid)
        assert stored_input is not None
        assert stored_input.is_rewritable_input
        assert stored_input.max_connections == 3
        assert stored_input.visibility_level == VisibilityLevel.PRIVATE
        assert stored_output is not None
        assert (
            stored_output.is_rewritable_input == output_io.is_rewritable_input
        )
        assert stored_output.max_connections == output_io.max_connections


def test_persisted_default_icons_use_the_expected_seed_for_each_resource(
    data: IsolatedData,
    history: FirmwareHistory,
    pinned_unit: Unit,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = data.token(history.user)
    monkeypatch.setattr(BackgroundJobs, "schedule", Mock())
    with data.composition.open(token) as scope:
        group = scope.resolve(CreateUnitGroup).execute("controllers")
        repo = scope.resolve(RegisterGitRepository).execute(
            RegisterRepository(
                platform=GitPlatform.GITLAB,
                repository_url="https://gitlab.example.test/test/project.git",
                is_public_repository=True,
            )
        )
    with data.composition.open(token) as scope:
        read = scope.resolve(ReadIcon)
        for icon_uuid, seed in (
            (history.user.icon_uuid, history.user.public_key),
            (pinned_unit.icon_uuid, str(pinned_unit.uuid)),
            (group.icon_uuid, str(group.uuid)),
            (repo.icon_uuid, repo.repository_url),
        ):
            assert icon_uuid is not None
            stored = read.execute(icon_uuid)
            expected = IconImage.generate(seed)
            assert bytes(stored.image_bin) == expected
            assert stored.size == len(expected)
            assert stored.image_hash == IconImage.md5(expected)


def test_incompatible_datapipe_config_preserves_the_saved_config(
    data: IsolatedData,
    history: FirmwareHistory,
    pinned_unit: Unit,
    redis: Redis,
) -> None:
    token = data.token(history.user)
    stream = MessageProcessorStream.NAME.value
    before = redis.xlen(stream)
    path = Path("tests/api_e2e/data/datapipe/data_pipe_bounded_counter.yaml")
    upload = Mock(
        spec=AsyncByteSource, read=AsyncMock(return_value=path.read_bytes())
    )
    with data.composition.open(token) as scope:
        output = scope.unit_io_repository.get_by_topic(
            pinned_unit.uuid, UnitIOTypeEnum.OUTPUT, "status"
        )
        assert output is not None
        assert output.data_pipe_yml
        with pytest.raises(DataPipeError) as error:
            asyncio.run(
                scope.resolve(SaveDataPipeConfig).execute(output.uuid, upload)
            )
        assert error.value.error_code == ErrorCode.DATAPIPE_IO_TYPE_MISMATCH

    with data.composition.open(token) as scope:
        current = scope.unit_io_repository.get(output.uuid)
        assert current is not None
        assert current.data_pipe_yml == output.data_pipe_yml
    assert redis.xlen(stream) == before
