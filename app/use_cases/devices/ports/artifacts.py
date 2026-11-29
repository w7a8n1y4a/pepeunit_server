from typing import Protocol

from app.entities.devices.firmware_contract import FirmwareArchiveFormat
from app.entities.repositories.repository import Repo
from app.entities.shared.json_value import JsonValue
from app.use_cases.telemetry.logs.records import UnitLog


class FirmwareArchives(Protocol):
    def create(
        self,
        source: Repo | None,
        commit: str,
        environment: dict[str, JsonValue],
        archive_format: FirmwareArchiveFormat,
        wbits: int,
        level: int,
    ) -> str: ...


class UnitLogExport(Protocol):
    def write(self, logs: list[UnitLog]) -> str: ...
