import uuid as uuid_pkg
from dataclasses import dataclass, field
from datetime import datetime


@dataclass(kw_only=True, eq=False)
class PanelsUnitIOs:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    is_last_data: bool = False
    is_forced_to_json: bool = False
    create_datetime: datetime
    creator_uuid: uuid_pkg.UUID | None = None
    unit_io_uuid: uuid_pkg.UUID | None = None
    dashboard_panels_uuid: uuid_pkg.UUID | None = None
