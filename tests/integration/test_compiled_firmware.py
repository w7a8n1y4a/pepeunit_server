import json
import zipfile
from dataclasses import dataclass, replace
from pathlib import Path
from unittest.mock import Mock

import pytest
from git import Actor
from git import Repo as GitRepository
from pepeunit_client.file_manager import FileManager

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.devices.firmware_contract import (
    FirmwareArchiveFormat,
    ReservedEnvVariableName,
    StaticRepoFileName,
)
from app.entities.devices.protocol import (
    BackendTopicCommand,
    BackendTopicCommandKey,
    MqttQos,
    ReservedInputBaseTopic,
)
from app.entities.devices.unit_io import UnitIO
from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.error_codes import ErrorCode
from app.frameworks.settings.environment import settings
from app.use_cases.devices.commands.delivery import SendUnitCommand
from app.use_cases.devices.environment.access import SaveUnitEnvironment
from app.use_cases.devices.firmware.downloads import DownloadFirmware
from app.use_cases.devices.firmware.selection import ReadFirmwareVersion
from app.use_cases.devices.ports.messaging import MqttPublisher
from app.use_cases.devices.units.commands import NewUnit
from app.use_cases.devices.units.management import CreateUnit
from app.use_cases.shared.errors import GitRepoError, UnitError
from tests.integration.conftest import IsolatedData


@dataclass(frozen=True)
class CompiledRelease:
    token: str
    unit_input: NewUnit
    head: str
    tag: str
    asset: str


@pytest.fixture
def compiled_release(data: IsolatedData, tmp_path: Path) -> CompiledRelease:
    creator = data.user()
    repo = data.repository(creator)
    tag, platform = "1.0.0", "esp32"
    asset = "https://releases.example.test/1.0.0/esp32.bin"
    repo.releases_data = json.dumps({tag: [(platform, asset)]})
    with data.composition.open() as scope:
        scope.repo_repository.update(repo.uuid, repo)

    source = tmp_path / "compiled"
    manifest = Path("tests/api_e2e/data/unit_manifest/unit.yml")
    author = Actor("Integration fixture", "fixture@example.test")
    with GitRepository.init(source, initial_branch="main") as git:
        (source / StaticRepoFileName.UNIT_MANIFEST).write_bytes(
            manifest.read_bytes()
        )
        git.index.add([StaticRepoFileName.UNIT_MANIFEST])
        tagged = git.index.commit("Release", author=author, committer=author)
        git.create_tag(tag, tagged)
        head = git.index.commit("No release", author=author, committer=author)
        cache = Path(settings.pu_save_repo_path) / str(repo.uuid)
        GitRepository.clone_from(source, cache).close()

    return CompiledRelease(
        token=data.token(creator),
        unit_input=NewUnit(
            repo_uuid=repo.uuid,
            name="thermometer",
            visibility_level=VisibilityLevel.PRIVATE,
            target_branch="main",
            is_auto_update_unit=False,
            is_only_tag_update=False,
            target_commit=tagged.hexsha,
            target_firmware_platform=platform,
        ),
        head=head.hexsha,
        tag=tag,
        asset=asset,
    )


@pytest.mark.parametrize(
    "missing_tag", [True, False], ids=["untagged", "missing-asset"]
)
def test_compiled_unit_requires_a_tag_and_a_matching_release_asset(
    data: IsolatedData, compiled_release: CompiledRelease, missing_tag: bool
) -> None:
    new_unit = compiled_release.unit_input
    if missing_tag:
        new_unit = replace(new_unit, target_commit=compiled_release.head)
        code = ErrorCode.GIT_REPO_COMMIT_WITHOUT_TAG
    else:
        new_unit = replace(
            new_unit, target_firmware_platform="missing-platform"
        )
        code = ErrorCode.GIT_REPO_PLATFORM_NOT_FOUND
    with data.composition.open(compiled_release.token) as scope:
        with pytest.raises(GitRepoError) as rejected:
            scope.resolve(CreateUnit).execute(new_unit)
        assert rejected.value.error_code == code
    with data.composition.open() as scope:
        assert scope.unit_repository.get_all_count() == 0


def test_compiled_firmware_packages_only_the_environment_and_dispatches_the_release(
    data: IsolatedData, compiled_release: CompiledRelease
) -> None:
    mqtt = Mock(spec=MqttPublisher)
    data.composition.processes.mqtt = mqtt
    with data.composition.open(compiled_release.token) as scope:
        unit = scope.resolve(CreateUnit).execute(compiled_release.unit_input)
        assert unit.is_compilable_unit
        version = scope.resolve(ReadFirmwareVersion).execute(unit.uuid)
        assert version.tag == compiled_release.tag
        assert version.commit == compiled_release.unit_input.target_commit
        download = scope.resolve(DownloadFirmware)
        with pytest.raises(UnitError) as rejected:
            download.execute(unit.uuid, FirmwareArchiveFormat.ZIP)
        assert rejected.value.error_code == ErrorCode.GIT_REPO_ENV_UNRESOLVED
        scope.resolve(SaveUnitEnvironment).execute(
            unit.uuid, '{"PROBE_PIN": 7}'
        )
        path = Path(download.execute(unit.uuid, FirmwareArchiveFormat.ZIP))
        try:
            with zipfile.ZipFile(path) as archive:
                assert archive.namelist() == [StaticRepoFileName.ENV]
                env = FileManager.parse_env(
                    archive.read(StaticRepoFileName.ENV).decode()
                )
                assert env["PROBE_PIN"] == 7
                assert (
                    env[ReservedEnvVariableName.PU_COMMIT_VERSION]
                    == version.commit
                )
        finally:
            path.unlink()

        update_input = scope.unit_io_repository.get_by_topic(
            unit.uuid, UnitIOTypeEnum.INPUT, ReservedInputBaseTopic.UPDATE
        )
        assert update_input is not None
        assert scope.resolve(SendUnitCommand).execute(
            unit.uuid, BackendTopicCommand.UPDATE
        )
        mqtt.publish.assert_called_once_with(
            UnitIO.topic_for(settings.pu_domain, update_input.uuid),
            {
                BackendTopicCommandKey.COMMAND: BackendTopicCommand.UPDATE.value,
                BackendTopicCommandKey.COMMIT_VERSION: version.commit,
                BackendTopicCommandKey.COMPILED_FIRMWARE_LINK: compiled_release.asset,
            },
            MqttQos.AT_LEAST_ONCE,
        )
