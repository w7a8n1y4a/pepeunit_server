import uuid as uuid_pkg
from datetime import datetime
from typing import Protocol

from app.entities.identity.user import User
from app.entities.notifications.enums import NotificationType
from app.entities.notifications.notification import Notification
from app.entities.notifications.preferences import NotificationSettings
from app.use_cases.shared.queries.filters import NotificationQuery


class NotificationStore(Protocol):
    def bulk_create(
        self, notifications: list[Notification]
    ) -> list[Notification]: ...

    def create(self, obj: Notification) -> Notification: ...

    def delete_older_than(
        self, kind: NotificationType, before: datetime, limit: int
    ) -> int: ...

    def get(
        self, uuid: uuid_pkg.UUID, is_visible: bool = False
    ) -> Notification | None: ...

    def has_recent(self, kind: NotificationType, since: datetime) -> bool: ...

    def list(
        self,
        user_uuid: uuid_pkg.UUID,
        filters: NotificationQuery,
        is_visible: bool = False,
    ) -> tuple[int, list[Notification]]: ...

    def lock_unprocessed(
        self, limit: int
    ) -> list[tuple[Notification, User, NotificationSettings]]: ...

    def mark_all_read(
        self,
        user_uuid: uuid_pkg.UUID,
        read_datetime: datetime,
        is_visible: bool = False,
    ) -> int: ...

    def mark_processed(self, notifications: list[Notification]) -> None: ...

    def update(
        self, uuid: uuid_pkg.UUID, obj: Notification
    ) -> Notification: ...


class NotificationSettingsStore(Protocol):
    def create(self, obj: NotificationSettings) -> NotificationSettings: ...

    def get_or_create(
        self, user_uuid: uuid_pkg.UUID
    ) -> NotificationSettings: ...

    def list_scheduled(
        self, scheduled_notification_time: str
    ) -> list[User]: ...

    def update(
        self, uuid: uuid_pkg.UUID, obj: NotificationSettings
    ) -> NotificationSettings: ...
