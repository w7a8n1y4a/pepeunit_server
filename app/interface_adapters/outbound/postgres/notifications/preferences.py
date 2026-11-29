import uuid as uuid_pkg

from sqlmodel import Session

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
        row = (
            self.db.query(NotificationSettingsRow)
            .filter(NotificationSettingsRow.user_uuid == user_uuid)
            .first()
        )
        return self.to_entity(row)

    def get_or_create(self, user_uuid: uuid_pkg.UUID) -> NotificationSettings:
        settings_row = self.get_by_user(user_uuid)
        if settings_row:
            return settings_row
        return self.create(NotificationSettings.for_user(user_uuid))

    def list_scheduled(self, scheduled_notification_time: str) -> list[User]:
        rows = (
            self.db.query(UserRow)
            .join(
                NotificationSettingsRow,
                NotificationSettingsRow.user_uuid == UserRow.uuid,
            )
            .filter(
                NotificationSettingsRow.is_scheduled_alert_enable.is_(True),
                NotificationSettingsRow.scheduled_notification_time
                == scheduled_notification_time,
                UserRow.status != UserStatus.BLOCKED.value,
            )
            .all()
        )
        return [self.read_entity(row, User) for row in rows]
