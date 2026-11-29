import uuid as uuid_pkg
from dataclasses import dataclass
from datetime import datetime

from app.entities.telemetry.enums import LogLevel
from app.use_cases.shared.utc import UtcInstant


@dataclass(kw_only=True, slots=True)
class UnitErrorCount:
    unit_uuid: uuid_pkg.UUID
    count: int


@dataclass(kw_only=True, slots=True)
class UnitLog:
    uuid: uuid_pkg.UUID
    level: LogLevel
    unit_uuid: uuid_pkg.UUID
    text: str
    create_datetime: datetime
    expiration_datetime: datetime

    def to_log_line(self) -> str:
        dt = UtcInstant.naive(self.create_datetime)
        timestamp = (
            f"{dt.strftime('%Y-%m-%d %H:%M:%S')},{dt.microsecond // 1000:03d}"
        )
        return f"{self.level.value.upper()} - {timestamp} - {self.text}"
