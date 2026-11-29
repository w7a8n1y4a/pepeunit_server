import builtins
import uuid as uuid_pkg

from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.enums import OrderByDate
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.entities.telemetry.enums import LogLevel
from app.use_cases.devices.ports.artifacts import UnitLogExport
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import UnitError
from app.use_cases.shared.queries.filters import UnitLogQuery
from app.use_cases.shared.validation.values import is_valid_object
from app.use_cases.telemetry.logs.records import UnitLog
from app.use_cases.telemetry.ports.monitoring import DataPipeSamples, UnitLogs


class ListUnitLogs:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        unit_log_repository: UnitLogs,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.unit_log_repository = unit_log_repository
        self.unit_repository = unit_repository

    def execute(
        self, filters: UnitLogQuery
    ) -> tuple[int, builtins.list[UnitLog]]:
        self.identity.authorization.check_access(
            [AgentType.USER, AgentType.UNIT]
        )
        unit = self.unit_repository.get(filters.uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_ownership(
            unit, [OwnershipType.CREATOR, OwnershipType.UNIT]
        )
        return self.unit_log_repository.list(filters)


class ExportUnitLogs:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        log_export: UnitLogExport,
        unit_log_repository: UnitLogs,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.log_export = log_export
        self.unit_log_repository = unit_log_repository
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID) -> tuple[str, str]:
        self.identity.authorization.check_access(
            [AgentType.USER, AgentType.UNIT]
        )
        unit = self.unit_repository.get(uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_ownership(
            unit, [OwnershipType.CREATOR, OwnershipType.UNIT]
        )
        _, logs = self.unit_log_repository.list(
            UnitLogQuery(
                uuid=uuid,
                level=[item.value for item in LogLevel],
                order_by_create_date=OrderByDate.asc,
            )
        )
        return (self.log_export.write(logs), f"{unit.name}.log")

    @staticmethod
    def is_valid_level(level: int):
        available_values_list = list(range(-1, 10))
        if level not in available_values_list:
            msg = f"Level {level} is not valid, available {available_values_list}"
            raise UnitError(msg, code=ErrorCode.UNIT_LEVEL_INVALID)


class ClearUnitHistory:
    def __init__(
        self,
        *,
        data_pipe_repository: DataPipeSamples,
        unit_log_repository: UnitLogs,
    ) -> None:
        self.data_pipe_repository = data_pipe_repository
        self.unit_log_repository = unit_log_repository

    def execute(
        self, unit_uuid: uuid_pkg.UUID, unit_io_uuids: list[uuid_pkg.UUID]
    ) -> None:
        if unit_io_uuids:
            samples = self.data_pipe_repository
            samples.bulk_delete(unit_io_uuids)
            samples.delete_resource_windows(unit_io_uuids)
        self.unit_log_repository.delete(unit_uuid)
