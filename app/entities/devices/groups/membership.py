import uuid as uuid_pkg
from dataclasses import dataclass, field


@dataclass(kw_only=True, eq=False)
class UnitGroupUnit:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    unit_group_uuid: uuid_pkg.UUID
    unit_uuid: uuid_pkg.UUID
