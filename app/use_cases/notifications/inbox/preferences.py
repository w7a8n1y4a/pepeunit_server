from dataclasses import asdict

from app.entities.identity.enums import AgentType
from app.entities.notifications.preferences import NotificationSettings
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.notifications.inbox.checks import NotificationAvailability
from app.use_cases.notifications.ports.storage import NotificationSettingsStore
from app.use_cases.notifications.shared.commands import (
    NotificationPreferencesChange,
)


class ReadNotificationSettings:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        notification_availability: NotificationAvailability,
        notification_settings_repository: NotificationSettingsStore,
    ) -> None:
        self.identity = identity
        self.notification_availability = notification_availability
        self.notification_settings_repository = (
            notification_settings_repository
        )

    def execute(self) -> NotificationSettings:
        self.notification_availability.is_notification_enable()
        self.identity.authorization.check_access([AgentType.USER])
        return self.notification_settings_repository.get_or_create(
            self.identity.current_agent.uuid
        )


class ChangeNotificationSettings:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        notification_availability: NotificationAvailability,
        notification_settings_repository: NotificationSettingsStore,
    ) -> None:
        self.identity = identity
        self.notification_availability = notification_availability
        self.notification_settings_repository = (
            notification_settings_repository
        )

    def execute(
        self, data: NotificationPreferencesChange
    ) -> NotificationSettings:
        self.notification_availability.is_notification_enable()
        self.identity.authorization.check_access([AgentType.USER])
        settings_row = self.notification_settings_repository.get_or_create(
            self.identity.current_agent.uuid
        )
        for field, value in asdict(data).items():
            if value is not None:
                setattr(settings_row, field, value)
        return self.notification_settings_repository.update(
            settings_row.uuid, settings_row
        )
