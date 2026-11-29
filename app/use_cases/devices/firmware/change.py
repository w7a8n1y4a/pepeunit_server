import uuid as uuid_pkg

from app.entities.devices.firmware import InvalidFirmwareSelection
from app.entities.devices.unit import Unit, UnitRevision
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.firmware.errors import FirmwareSelectionError
from app.use_cases.devices.firmware.installation import (
    PrepareFirmwareChange,
    SendFirmwareUpdate,
)
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.devices.units.names import UnitNames
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.ports.unit_of_work import UnitOfWork
from app.use_cases.shared.validation.values import is_valid_object


class ChangeFirmware:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        prepare_firmware_change: PrepareFirmwareChange,
        send_firmware_update: SendFirmwareUpdate,
        transaction: UnitOfWork,
        unit_names: UnitNames,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.prepare_firmware_change = prepare_firmware_change
        self.send_firmware_update = send_firmware_update
        self.transaction = transaction
        self.unit_names = unit_names
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID, data: UnitRevision) -> Unit:
        self.identity.authorization.check_access([AgentType.USER])
        with self.transaction:
            unit = self.unit_repository.get(uuid, for_update=True)
            is_valid_object(unit, NotFoundEntity.UNIT)
            self.identity.authorization.check_ownership(
                unit, [OwnershipType.CREATOR]
            )
            name = unit.name if data.name is None else data.name
            self.unit_names.validate_name(name)
            try:
                unit.revise(data)
            except InvalidFirmwareSelection as error:
                raise FirmwareSelectionError(error) from error
            commit, tag, manifest = self.prepare_firmware_change.execute(unit)
        self.send_firmware_update.execute(
            unit.uuid, commit, tag, manifest, suppress_mqtt_error=True
        )
        return self.unit_repository.get(unit.uuid) or unit
