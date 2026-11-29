import uuid as uuid_pkg
from dataclasses import dataclass, field
from typing import ClassVar

from app.entities.notifications.enums import NotificationType


@dataclass(kw_only=True, eq=False)
class NotificationSettings:
    DEFAULT_SCHEDULE: ClassVar[str] = "16:00"

    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    user_uuid: uuid_pkg.UUID
    is_scheduled_alert_enable: bool = True
    scheduled_notification_time: str = DEFAULT_SCHEDULE
    is_data_pipe_alert_enable: bool = True
    is_telegram_alert_enable: bool = True

    def allows(self, notification_type: str) -> bool:
        match NotificationType(notification_type):
            case NotificationType.DATA_PIPE_ALERT:
                return self.is_data_pipe_alert_enable
            case (
                NotificationType.INSTANCE_DAILY_STATE
                | NotificationType.UNIT_DAILY_SUMMARY
            ):
                return self.is_scheduled_alert_enable
            case _:
                return True

    @classmethod
    def for_user(cls, user_uuid: uuid_pkg.UUID) -> NotificationSettings:
        return cls(user_uuid=user_uuid)
