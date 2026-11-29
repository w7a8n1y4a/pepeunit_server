import uuid as uuid_pkg

from sqlmodel import Session, select

from app.entities.identity.enums import UserStatus
from app.entities.identity.user import User
from app.entities.notifications.preferences import NotificationSettings
from app.interface_adapters.outbound.postgres.rows.identity.user import UserRow
from app.interface_adapters.outbound.postgres.rows.notifications.preferences import (
    NotificationSettingsRow,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)


class NotificationSettingsRepository(
    BaseRepository[NotificationSettings, NotificationSettingsRow]
):
    def __init__(self, db: Session) -> None:
        super().__init__(NotificationSettingsRow, NotificationSettings, db)

    def get_by_user(
        self, user_uuid: uuid_pkg.UUID
    ) -> NotificationSettings | None:
        statement = (
            select(NotificationSettingsRow)
            .where(NotificationSettingsRow.user_uuid == user_uuid)
            .limit(1)
        )
        return self.to_entity(self.db.exec(statement).first())

    def get_or_create(self, user_uuid: uuid_pkg.UUID) -> NotificationSettings:
        settings_row = self.get_by_user(user_uuid)
        if settings_row:
            return settings_row
        return self.create(NotificationSettings.for_user(user_uuid))

    def list_scheduled(self, scheduled_notification_time: str) -> list[User]:
        statement = (
            select(UserRow)
            .join(
                NotificationSettingsRow,
                NotificationSettingsRow.user_uuid == UserRow.uuid,
            )
            .where(
                NotificationSettingsRow.is_scheduled_alert_enable.is_(True),
                NotificationSettingsRow.scheduled_notification_time
                == scheduled_notification_time,
                UserRow.status != UserStatus.BLOCKED.value,
            )
        )
        return [self.read_entity(row, User) for row in self.db.exec(statement)]
