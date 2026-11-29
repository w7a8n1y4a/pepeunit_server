import uuid as uuid_pkg
from dataclasses import dataclass
from datetime import datetime


@dataclass(kw_only=True, slots=True)
class LastValue:
    unit_io_uuid: uuid_pkg.UUID
    state: str
    last_update_datetime: datetime
