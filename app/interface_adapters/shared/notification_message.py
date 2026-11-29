import uuid as uuid_pkg
from datetime import datetime

from pydantic import BaseModel

from app.entities.notifications.enums import NotificationType


class NotificationMessageData(BaseModel):
    uuid: uuid_pkg.UUID
    create_datetime: datetime
    type: NotificationType
    small_text: str
    table_text: str
    big_text: str | None = None
    is_read: bool
    read_datetime: datetime | None = None
    user_uuid: uuid_pkg.UUID
