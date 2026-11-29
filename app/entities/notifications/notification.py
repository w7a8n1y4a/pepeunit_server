import uuid as uuid_pkg
from dataclasses import dataclass, field
from datetime import datetime

from app.entities.notifications.enums import NotificationType
from app.entities.shared.json_value import JsonValue


@dataclass(kw_only=True, eq=False)
class Notification:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    create_datetime: datetime
    type: NotificationType
    data: dict[str, JsonValue] = field(default_factory=dict)
    is_read: bool = False
    read_datetime: datetime | None = None
    small_text: str | None = None
    table_text: str | None = None
    big_text: str | None = None
    is_processed: bool = False
    user_uuid: uuid_pkg.UUID

    @property
    def creator_uuid(self) -> uuid_pkg.UUID:
        return self.user_uuid

    def set_text(self, small: str, table: str, body: str | None) -> None:
        self.small_text = small
        self.table_text = table
        self.big_text = body

    def mark_read(self, at: datetime) -> None:
        self.is_read = True
        self.read_datetime = at
