import uuid as uuid_pkg
from dataclasses import dataclass
from datetime import datetime

from app.entities.telemetry.data_pipe_contract import TypeInputValue


@dataclass(kw_only=True, slots=True)
class TimeWindow:
    unit_io_uuid: uuid_pkg.UUID
    state: str
    state_type: TypeInputValue
    create_datetime: datetime
    expiration_datetime: datetime
    size: int
