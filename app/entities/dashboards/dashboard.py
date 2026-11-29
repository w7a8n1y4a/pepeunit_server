import uuid as uuid_pkg
from dataclasses import dataclass, field
from datetime import datetime


@dataclass(kw_only=True, eq=False)
class Dashboard:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    grafana_uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    name: str
    dashboard_url: str | None = None
    inc_last_version: int | None = None
    sync_status: str | None = None
    sync_error: str | None = None
    sync_last_datetime: datetime | None = None
    create_datetime: datetime
    creator_uuid: uuid_pkg.UUID | None = None
