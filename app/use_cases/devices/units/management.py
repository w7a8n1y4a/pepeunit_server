import datetime as dt
import uuid as uuid_pkg
from dataclasses import asdict

from app.entities.devices.unit import Unit
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.firmware.selection import ResolveFirmware
from app.use_cases.devices.io.synchronization import SynchronizeUnitIO
from app.use_cases.devices.ports.messaging import MessageProcessorNotifier
from app.use_cases.devices.ports.unit_storage import UnitIOStore, UnitStore
from app.use_cases.devices.units.commands import NewUnit
from app.use_cases.devices.units.history import ClearUnitHistory
from app.use_cases.devices.units.names import UnitNames
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.accounts import IconStore
from app.use_cases.repositories.ports.worktrees import RepositoryStore
from app.use_cases.shared.ports.images import IconImages
from app.use_cases.shared.ports.unit_of_work import UnitOfWork
from app.use_cases.shared.queries.filters import UnitQuery
from app.use_cases.shared.validation.values import is_valid_object


class CreateUnit:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        icon_repository: IconStore,
        images: IconImages,
        notifier: MessageProcessorNotifier,
        repo_repository: RepositoryStore,
        resolve_firmware: ResolveFirmware,
        synchronize_unit_io: SynchronizeUnitIO,
        transaction: UnitOfWork,
        unit_names: UnitNames,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.icon_repository = icon_repository
        self.images = images
        self.notifier = notifier
        self.repo_repository = repo_repository
        self.resolve_firmware = resolve_firmware
        self.synchronize_unit_io = synchronize_unit_io
        self.transaction = transaction
        self.unit_names = unit_names
        self.unit_repository = unit_repository

    def execute(self, data: NewUnit) -> Unit:
        self.identity.authorization.check_access([AgentType.USER])
        self.unit_names.validate_name(data.name)
        repo = self.repo_repository.get(data.repo_uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        self.identity.authorization.check_repo_access(repo)
        now = dt.datetime.now(dt.UTC)
        unit = Unit(
            creator_uuid=self.identity.current_agent.uuid,
            create_datetime=now,
            last_update_datetime=now,
            **asdict(data),
        )
        _, _, manifest, _ = self.resolve_firmware.execute(repo, unit)
        with self.transaction:
            unit.icon_uuid = self.icon_repository.stage_image(
                self.images.generate(str(unit.uuid))
            ).uuid
            self.unit_repository.stage(unit)
            self.synchronize_unit_io.execute(unit, manifest)
            self.unit_repository.stage_changes(unit)
        self.notifier.reload()
        return unit


class ReadUnit:
    def __init__(
        self, *, identity: RequestIdentity, unit_repository: UnitStore
    ) -> None:
        self.identity = identity
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID) -> Unit:
        self.identity.authorization.check_access(
            [AgentType.BOT, AgentType.USER, AgentType.UNIT]
        )
        unit = self.unit_repository.get(uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_visibility(unit)
        return unit


class ListUnits:
    def __init__(
        self, *, identity: RequestIdentity, unit_repository: UnitStore
    ) -> None:
        self.identity = identity
        self.unit_repository = unit_repository

    def execute(
        self, filters: UnitQuery, is_include_output_unit_ios: bool = False
    ) -> tuple[int, list[tuple[Unit, list[UnitIO]]]]:
        self.identity.authorization.check_access(
            [AgentType.BOT, AgentType.USER, AgentType.UNIT]
        )
        return self.unit_repository.list(
            filters,
            viewer=self.identity.current_agent,
            is_include_output_unit_ios=is_include_output_unit_ios,
        )


class RemoveUnit:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        clear_unit_history: ClearUnitHistory,
        notifier: MessageProcessorNotifier,
        unit_io_repository: UnitIOStore,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.clear_unit_history = clear_unit_history
        self.notifier = notifier
        self.unit_io_repository = unit_io_repository
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID) -> None:
        self.identity.authorization.check_access([AgentType.USER])
        unit = self.unit_repository.get(uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_ownership(
            unit, [OwnershipType.CREATOR]
        )
        unit_io_uuids = [
            unit_io.uuid
            for unit_io in self.unit_io_repository.list_for_unit(unit.uuid)
        ]
        self.unit_repository.delete(unit.uuid)
        self.notifier.reload()
        self.clear_unit_history.execute(unit.uuid, unit_io_uuids)
