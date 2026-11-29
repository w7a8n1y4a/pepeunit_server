import uuid as uuid_pkg

from app.entities.devices.manifest.definition import UnitDefinition
from app.entities.devices.protocol import BackendTopicCommand
from app.entities.devices.unit import Unit
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.commands.delivery import SendUnitCommand
from app.use_cases.devices.environment.assembly import UnitEnvironment
from app.use_cases.devices.firmware.selection import ResolveFirmware
from app.use_cases.devices.io.synchronization import SynchronizeUnitIO
from app.use_cases.devices.ports.messaging import MessageProcessorNotifier
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.repositories.ports.worktrees import RepositoryStore
from app.use_cases.shared.errors import MqttError
from app.use_cases.shared.validation.values import is_valid_object


class PrepareFirmwareChange:
    def __init__(
        self,
        *,
        repo_repository: RepositoryStore,
        resolve_firmware: ResolveFirmware,
        synchronize_unit_io: SynchronizeUnitIO,
        unit_environment: UnitEnvironment,
        unit_repository: UnitStore,
    ) -> None:
        self.repo_repository = repo_repository
        self.resolve_firmware = resolve_firmware
        self.synchronize_unit_io = synchronize_unit_io
        self.unit_environment = unit_environment
        self.unit_repository = unit_repository

    def execute(self, unit: Unit) -> tuple[str, str | None, UnitDefinition]:
        repo = self.repo_repository.get(unit.repo_uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        selected_commit, selected_tag, manifest, dictionary = (
            self.resolve_firmware.execute(repo, unit)
        )
        if unit.cipher_env_dict:
            env = self.unit_environment.generate_unified_env(
                unit, manifest, dictionary, selected_commit
            )
            self.unit_environment.save_validated_env(
                unit, manifest, dictionary, env
            )
        self.synchronize_unit_io.execute(unit, manifest)
        self.unit_repository.stage_changes(unit)
        return (selected_commit, selected_tag, manifest)


class SendFirmwareUpdate:
    def __init__(
        self,
        *,
        notifier: MessageProcessorNotifier,
        send_unit_command: SendUnitCommand,
    ) -> None:
        self.notifier = notifier
        self.send_unit_command = send_unit_command

    def execute(
        self,
        uuid: uuid_pkg.UUID,
        commit: str,
        tag: str | None,
        manifest: UnitDefinition,
        *,
        suppress_mqtt_error: bool = False,
    ) -> None:
        self.notifier.reload()
        try:
            self.send_unit_command.execute(
                uuid=uuid,
                command=BackendTopicCommand.UPDATE,
                is_auto_update=True,
                selected_commit_and_tag=(commit, tag),
                manifest=manifest,
            )
        except MqttError:
            if not suppress_mqtt_error:
                raise
