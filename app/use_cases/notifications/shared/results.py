import uuid as uuid_pkg
from dataclasses import dataclass
from datetime import datetime

from app.entities.notifications.enums import NotificationType


@dataclass(frozen=True, slots=True, kw_only=True)
class NotificationMessage:
    uuid: uuid_pkg.UUID
    create_datetime: datetime
    type: NotificationType
    small_text: str
    table_text: str
    big_text: str | None
    is_read: bool
    read_datetime: datetime | None
    user_uuid: uuid_pkg.UUID
