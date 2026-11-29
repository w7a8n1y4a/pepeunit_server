import uuid as uuid_pkg
from dataclasses import dataclass, field
from datetime import datetime


@dataclass(kw_only=True, eq=False)
class Icon:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    image_bin: bytes
    create_datetime: datetime
    size: int
    image_hash: str
