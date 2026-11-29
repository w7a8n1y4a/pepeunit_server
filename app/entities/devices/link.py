import uuid as uuid_pkg
from dataclasses import dataclass, field


@dataclass(kw_only=True, eq=False)
class Link:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    output_uuid: uuid_pkg.UUID | None = None
    input_uuid: uuid_pkg.UUID | None = None
    creator_uuid: uuid_pkg.UUID | None = None
