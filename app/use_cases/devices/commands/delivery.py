import datetime as dt
import uuid as uuid_pkg

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.devices.manifest.contract import FieldKey
from app.entities.devices.manifest.definition import UnitDefinition
from app.entities.devices.protocol import (
    BackendTopicCommand,
    BackendTopicCommandKey,
    MqttQos,
    ReservedInputBaseTopic,
)
from app.entities.devices.unit import Unit
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.repositories.repository import Repo
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.firmware.commits import FindFirmwareCommit
from app.use_cases.devices.firmware.release_assets import ReleaseAssets
from app.use_cases.devices.manifest.reading import ReadCommittedManifest
from app.use_cases.devices.ports.messaging import MqttPublisher
from app.use_cases.devices.ports.unit_storage import UnitIOStore, UnitStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.repositories.ports.worktrees import (
    RepositoryStore,
)
from app.use_cases.shared.errors import MqttError
from app.use_cases.shared.ports.configuration import InstanceAddress
from app.use_cases.shared.validation.values import is_valid_object
from app.use_cases.telemetry.ports.monitoring import UnitLogs


class SendUnitCommand:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        environment: InstanceAddress,
        find_firmware_commit: FindFirmwareCommit,
        mqtt_publisher: MqttPublisher,
        read_committed_manifest: ReadCommittedManifest,
        repo_repository: RepositoryStore,
        unit_io_repository: UnitIOStore,
        unit_log_repository: UnitLogs,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.environment = environment
        self.find_firmware_commit = find_firmware_commit
        self.mqtt_publisher = mqtt_publisher
        self.read_committed_manifest = read_committed_manifest
        self.repo_repository = repo_repository
        self.unit_io_repository = unit_io_repository
        self.unit_log_repository = unit_log_repository
        self.unit_repository = unit_repository

    def execute(
        self,
        uuid: uuid_pkg.UUID,
        command: BackendTopicCommand,
        is_auto_update: bool = False,
        *,
        selected_commit_and_tag: tuple[str, str | None] | None = None,
        manifest: UnitDefinition | None = None,
    ) -> bool:
        if not is_auto_update:
            self.identity.authorization.check_access(
                [AgentType.USER, AgentType.UNIT]
            )
        unit = self.unit_repository.get(uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        if not is_auto_update:
            self.identity.authorization.check_ownership(
                unit, [OwnershipType.CREATOR, OwnershipType.UNIT]
            )
        repo = self.repo_repository.get(unit.repo_uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        rechecked_commit_and_tag = self.find_firmware_commit.execute(
            repo, unit.firmware
        )
        if (
            selected_commit_and_tag is not None
            and selected_commit_and_tag[0] != rechecked_commit_and_tag[0]
        ):
            return False
        selected_commit, selected_tag = (
            selected_commit_and_tag or rechecked_commit_and_tag
        )
        input_name = ReservedInputBaseTopic[command.name]
        if manifest is None:
            manifest, _ = self.read_committed_manifest.execute(
                repo, selected_commit
            )
        field = manifest.input.get(input_name)
        if field is None:
            return False
        unit_io = self.unit_io_repository.get_by_topic(
            unit.uuid, UnitIOTypeEnum.INPUT, input_name
        )
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        message = self.build_command_payload(
            command, repo, unit, selected_commit, selected_tag
        )
        if command == BackendTopicCommand.LOG_SYNC:
            self.unit_log_repository.delete(unit.uuid)
        try:
            self.mqtt_publisher.publish(
                UnitIO.topic_for(self.environment.pu_domain, unit_io.uuid),
                message,
                MqttQos(field[FieldKey.QOS]),
            )
        except MqttError as error:
            if command == BackendTopicCommand.UPDATE:
                unit.record_firmware_error(error.message)
                self.unit_repository.update(unit.uuid, unit)
            raise
        if command == BackendTopicCommand.UPDATE:
            unit.record_firmware_request(dt.datetime.now(dt.UTC))
            self.unit_repository.update(unit.uuid, unit)
        return True

    def build_command_payload(
        self,
        command: BackendTopicCommand,
        repo: Repo,
        unit: Unit,
        selected_commit: str,
        selected_tag: str | None,
    ) -> dict[BackendTopicCommandKey, str]:
        payload = {BackendTopicCommandKey.COMMAND: command.value}
        if command != BackendTopicCommand.UPDATE:
            return payload
        payload[BackendTopicCommandKey.COMMIT_VERSION] = selected_commit
        if unit.is_compilable_unit:
            _, link = ReleaseAssets.find(
                repo, selected_tag, unit.target_firmware_platform
            )
            payload[BackendTopicCommandKey.COMPILED_FIRMWARE_LINK] = link
        return payload


class ListUnitCommands:
    def __init__(self, *, unit_io_repository: UnitIOStore) -> None:
        self.unit_io_repository = unit_io_repository

    def execute(self, unit_uuid: uuid_pkg.UUID) -> list[BackendTopicCommand]:
        topics = self.unit_io_repository.get_topic_uuids(unit_uuid)
        return [
            command
            for command in BackendTopicCommand
            if (UnitIOTypeEnum.INPUT, ReservedInputBaseTopic[command.name])
            in topics
        ]
