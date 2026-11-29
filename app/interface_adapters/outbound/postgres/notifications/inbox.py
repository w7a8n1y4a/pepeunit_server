import logging
import uuid as uuid_pkg
from datetime import datetime

from sqlalchemy import delete, literal, update
from sqlalchemy.exc import DataError, IntegrityError
from sqlmodel import Session, col, select

from app.entities.identity.user import User
from app.entities.notifications.enums import NotificationType
from app.entities.notifications.notification import Notification
from app.entities.notifications.preferences import NotificationSettings
from app.interface_adapters.outbound.postgres.rows.identity.user import UserRow
from app.interface_adapters.outbound.postgres.rows.notifications.notification import (
    NotificationRow,
)
from app.interface_adapters.outbound.postgres.rows.notifications.preferences import (
    NotificationSettingsRow,
)
from app.interface_adapters.outbound.postgres.shared.queries import (
    apply_enums,
    apply_offset_and_limit,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)
from app.use_cases.shared.queries.filters import NotificationQuery
from app.use_cases.shared.utc import UtcInstant


class NotificationRepository(BaseRepository[Notification, NotificationRow]):
    def __init__(self, db: Session) -> None:
        super().__init__(NotificationRow, Notification, db)

    def get(
        self, uuid: uuid_pkg.UUID, is_visible: bool = False
    ) -> Notification | None:
        query = self.db.query(NotificationRow).filter(
            NotificationRow.uuid == uuid
        )
        if is_visible:
            query = query.filter(
                NotificationRow.is_processed.is_(True),
                NotificationRow.table_text.is_not(None),
            )
        return self.to_entity(query.first())

    def list(
        self,
        user_uuid: uuid_pkg.UUID,
        filters: NotificationQuery,
        is_visible: bool = False,
    ) -> tuple[int, list[Notification]]:
        query = self.db.query(NotificationRow).filter(
            NotificationRow.user_uuid == user_uuid
        )
        if is_visible:
            query = query.filter(
                NotificationRow.is_processed.is_(True),
                NotificationRow.table_text.is_not(None),
            )

        if filters.is_read is not None:
            query = query.filter(NotificationRow.is_read == filters.is_read)

        query = apply_enums(query, filters, {"type": NotificationRow.type})

        query = query.order_by(col(NotificationRow.create_datetime).desc())
        count, query = apply_offset_and_limit(query, filters)
        return count, [self.to_entity(row) for row in query.all()]

    def has_recent(self, kind: NotificationType, since: datetime) -> bool:
        statement = select(NotificationRow.uuid).where(
            NotificationRow.type == kind.value,
            NotificationRow.create_datetime > since,
        )
        return self.db.exec(statement.limit(1)).first() is not None

    def delete_older_than(
        self, kind: NotificationType, before: datetime, limit: int
    ) -> int:
        cutoff = literal(UtcInstant.naive(before))
        expired = (
            select(NotificationRow.uuid)
            .where(
                NotificationRow.type == kind.value,
                col(NotificationRow.create_datetime) < cutoff,
            )
            .order_by(col(NotificationRow.create_datetime))
            .limit(limit)
            .with_for_update(skip_locked=True)
            .cte()
        )
        statement = (
            delete(NotificationRow)
            .where(col(NotificationRow.uuid) == expired.c.uuid)
            .execution_options(synchronize_session=False)
        )
        result = self.db.execute(statement)
        self.db.commit()
        return result.rowcount or 0

    def bulk_create(
        self, notifications: list[Notification]
    ) -> list[Notification]:
        if not notifications:
            return []
        try:
            self.db.add_all(
                NotificationRow(**self.row_values(item))
                for item in notifications
            )
            self.db.commit()
        except DataError, IntegrityError:
            self.db.rollback()
        else:
            return notifications

        created = []
        for notification in notifications:
            notification_uuid = notification.uuid
            try:
                self.db.add(NotificationRow(**self.row_values(notification)))
                self.db.commit()
            except (DataError, IntegrityError) as error:
                self.db.rollback()
                logging.warning(
                    "Skip notification %s: %s",
                    notification_uuid,
                    type(error).__name__,
                )
            else:
                created.append(notification)
        return created

    def lock_unprocessed(
        self, limit: int
    ) -> list[tuple[Notification, User, NotificationSettings]]:
        """Locks one batch. Another worker skips these rows."""
        rows = (
            self.db.query(NotificationRow, UserRow, NotificationSettingsRow)
            .join(UserRow, UserRow.uuid == NotificationRow.user_uuid)
            .join(
                NotificationSettingsRow,
                NotificationSettingsRow.user_uuid == UserRow.uuid,
            )
            .filter(NotificationRow.is_processed.is_(False))
            .order_by(col(NotificationRow.create_datetime))
            .limit(limit)
            .with_for_update(skip_locked=True, of=NotificationRow)
            .all()
        )

        return [
            (
                self.to_entity(notification),
                self.read_entity(user, User),
                self.read_entity(settings, NotificationSettings),
            )
            for notification, user, settings in rows
        ]

    def mark_processed(self, notifications: list[Notification]) -> None:
        if not notifications:
            return
        for notification in notifications:
            self.stage_changes(notification)
        self.db.commit()

    def mark_all_read(
        self,
        user_uuid: uuid_pkg.UUID,
        read_datetime: datetime,
        is_visible: bool = False,
    ) -> int:
        statement = update(NotificationRow).where(
            NotificationRow.user_uuid == user_uuid,
            NotificationRow.is_read.is_(False),
        )
        if is_visible:
            statement = statement.where(
                NotificationRow.is_processed.is_(True),
                NotificationRow.table_text.is_not(None),
            )
        result = self.db.execute(
            statement.values(is_read=True, read_datetime=read_datetime)
        )
        self.db.commit()
        return result.rowcount or 0
