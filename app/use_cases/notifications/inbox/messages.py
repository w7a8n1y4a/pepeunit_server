import uuid as uuid_pkg
from datetime import UTC, datetime

from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.notifications.notification import Notification
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.notifications.inbox.checks import NotificationAvailability
from app.use_cases.notifications.ports.storage import NotificationStore
from app.use_cases.shared.queries.filters import NotificationQuery
from app.use_cases.shared.validation.values import is_valid_object


class ListNotifications:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        notification_availability: NotificationAvailability,
        notification_repository: NotificationStore,
    ) -> None:
        self.identity = identity
        self.notification_availability = notification_availability
        self.notification_repository = notification_repository

    def execute(
        self, filters: NotificationQuery
    ) -> tuple[int, list[Notification]]:
        self.notification_availability.is_notification_enable()
        self.identity.authorization.check_access([AgentType.USER])
        return self.notification_repository.list(
            self.identity.current_agent.uuid, filters, is_visible=True
        )


class ReadNotification:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        notification_availability: NotificationAvailability,
        notification_repository: NotificationStore,
    ) -> None:
        self.identity = identity
        self.notification_availability = notification_availability
        self.notification_repository = notification_repository

    def execute(self, uuid: uuid_pkg.UUID) -> Notification:
        self.notification_availability.is_notification_enable()
        self.identity.authorization.check_access([AgentType.USER])
        notification = self.notification_repository.get(uuid, is_visible=True)
        is_valid_object(notification, NotFoundEntity.NOTIFICATION)
        self.identity.authorization.check_ownership(
            notification, [OwnershipType.CREATOR]
        )
        return notification


class MarkNotificationRead:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        notification_availability: NotificationAvailability,
        notification_repository: NotificationStore,
    ) -> None:
        self.identity = identity
        self.notification_availability = notification_availability
        self.notification_repository = notification_repository

    def execute(self, uuid: uuid_pkg.UUID) -> Notification:
        self.notification_availability.is_notification_enable()
        self.identity.authorization.check_access([AgentType.USER])
        notification = self.notification_repository.get(uuid, is_visible=True)
        is_valid_object(notification, NotFoundEntity.NOTIFICATION)
        self.identity.authorization.check_ownership(
            notification, [OwnershipType.CREATOR]
        )
        if notification.is_read:
            return notification
        notification.mark_read(datetime.now(UTC))
        return self.notification_repository.update(
            notification.uuid, notification
        )


class MarkAllNotificationsRead:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        notification_availability: NotificationAvailability,
        notification_repository: NotificationStore,
    ) -> None:
        self.identity = identity
        self.notification_availability = notification_availability
        self.notification_repository = notification_repository

    def execute(self) -> int:
        self.notification_availability.is_notification_enable()
        self.identity.authorization.check_access([AgentType.USER])
        return self.notification_repository.mark_all_read(
            self.identity.current_agent.uuid,
            datetime.now(UTC),
            is_visible=True,
        )
