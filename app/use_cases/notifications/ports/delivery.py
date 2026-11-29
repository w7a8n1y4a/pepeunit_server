import uuid as uuid_pkg
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Protocol

from app.entities.notifications.notification import Notification
from app.use_cases.notifications.shared.results import NotificationMessage


class NotificationStream(Protocol):
    async def publish(self, notifications: list[Notification]) -> None: ...

    def subscribe(
        self, user_uuid: uuid_pkg.UUID
    ) -> AsyncGenerator[NotificationMessage | None]: ...


class TelegramAlerts(Protocol):
    def enqueue(self, chat_id: str, text: str) -> None: ...


@dataclass(frozen=True, slots=True, kw_only=True)
class NotificationText:
    small: str
    table: str
    body: str | None


class NotificationRenderer(Protocol):
    def render(self, notification: Notification) -> NotificationText: ...
