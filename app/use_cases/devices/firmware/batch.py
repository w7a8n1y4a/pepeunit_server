import logging

from app.entities.identity.enums import AgentType, UserRole
from app.entities.operations.enums import OperationTaskType
from app.entities.operations.task import OperationTask
from app.use_cases.devices.firmware.installation import (
    PrepareFirmwareChange,
    SendFirmwareUpdate,
)
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.operations.shared.job import BackgroundJob
from app.use_cases.operations.tasks.scheduling import StartOperation
from app.use_cases.shared.ports.unit_of_work import UnitOfWork
from app.use_cases.shared.queries.filters import UnitQuery


class UpdateUnitFleet:
    def __init__(
        self,
        *,
        prepare_firmware_change: PrepareFirmwareChange,
        send_firmware_update: SendFirmwareUpdate,
        transaction: UnitOfWork,
        unit_repository: UnitStore,
    ) -> None:
        self.prepare_firmware_change = prepare_firmware_change
        self.send_firmware_update = send_firmware_update
        self.transaction = transaction
        self.unit_repository = unit_repository

    def execute(self) -> str:
        _, units = self.unit_repository.list(
            UnitQuery(is_auto_update_unit=True)
        )
        unit_uuids = [unit.uuid for unit, _ in units]
        logging.info(f"{len(unit_uuids)} units update launched")
        success = 0
        error = 0
        for uuid in unit_uuids:
            try:
                with self.transaction:
                    unit = self.unit_repository.get(uuid, for_update=True)
                    if unit is None or not unit.is_auto_update_unit:
                        continue
                    commit, tag, manifest = (
                        self.prepare_firmware_change.execute(unit)
                    )
                self.send_firmware_update.execute(uuid, commit, tag, manifest)
                success += 1
            except Exception as exc:
                logging.warning("Failed to update unit %s: %s", uuid, exc)
                error += 1
        return f"Updated {success}, failed {error}"


class ScheduleFleetUpdate:
    def __init__(
        self, *, identity: RequestIdentity, start_operation: StartOperation
    ) -> None:
        self.identity = identity
        self.start_operation = start_operation

    def execute(self) -> OperationTask:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.ADMIN]
        )
        return self.start_operation.execute(
            BackgroundJob(
                operation=OperationTaskType.UPDATE_ALL_UNITS_FIRMWARE
            )
        )
