import uuid as uuid_pkg
from dataclasses import dataclass, field
from datetime import datetime


@dataclass(kw_only=True, eq=False)
class UnitGroup:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    icon_uuid: uuid_pkg.UUID | None = None
    name: str
    create_datetime: datetime
    creator_uuid: uuid_pkg.UUID
