import logging
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from operator import attrgetter

from app.entities.identity.enums import UserRole
from app.entities.identity.user import User
from app.entities.notifications.enums import NotificationType
from app.entities.notifications.notification import Notification
from app.entities.telemetry.enums import LogLevel
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.notifications.ports.storage import (
    NotificationSettingsStore,
    NotificationStore,
)
from app.use_cases.notifications.shared.payloads import (
    InstanceDailySummary,
    UnitDailySummary,
    UnitErrorCount,
)
from app.use_cases.shared.queries.filters import UnitQuery
from app.use_cases.telemetry.ports.monitoring import BackendLogs, UnitLogs


class GenerateScheduledNotifications:
    SCHEDULED_LOG_WINDOW = timedelta(days=1)

    INSTANCE_ERROR_GROUPS = 3

    UNIT_SUMMARY_LIMIT = 10

    ALERT_LEVELS = [LogLevel.ERROR.value, LogLevel.CRITICAL.value]

    def __init__(
        self,
        *,
        loki_repository: BackendLogs,
        notification_repository: NotificationStore,
        notification_settings_repository: NotificationSettingsStore,
        rollback: Callable[[], None],
        unit_log_repository: UnitLogs,
        unit_repository: UnitStore,
    ) -> None:
        self.loki_repository = loki_repository
        self.notification_repository = notification_repository
        self.notification_settings_repository = (
            notification_settings_repository
        )
        self.rollback = rollback
        self.unit_log_repository = unit_log_repository
        self.unit_repository = unit_repository

    def execute(self) -> list[Notification]:
        moment = datetime.now(UTC)
        users = self.notification_settings_repository.list_scheduled(
            moment.strftime("%H:%M")
        )
        try:
            notifications = self.instance_daily_state(users, moment)
        except Exception:
            logging.exception("Failed to generate daily instance summary")
            notifications = []
        notifications.extend(self.unit_daily_summary(users, moment))
        return self.notification_repository.bulk_create(notifications)

    def instance_daily_state(
        self, users: list[User], moment: datetime
    ) -> list[Notification]:
        admins = [
            user
            for user in users
            if user.role in {UserRole.ADMIN, UserRole.OWNER}
        ]
        if not admins:
            return []
        groups = self.loki_repository.backend_error_groups(
            self.INSTANCE_ERROR_GROUPS
        )
        data = asdict(InstanceDailySummary(errors=groups))
        return [
            Notification(
                create_datetime=moment,
                type=NotificationType.INSTANCE_DAILY_STATE.value,
                data=data,
                is_read=False,
                is_processed=False,
                user_uuid=user.uuid,
            )
            for user in admins
        ]

    def unit_daily_summary(
        self, users: list[User], moment: datetime
    ) -> list[Notification]:
        notifications = []
        for user in users:
            user_uuid = user.uuid
            try:
                ranked = self.unit_error_counts(user, moment)
                if ranked:
                    notifications.append(
                        Notification(
                            create_datetime=moment,
                            type=NotificationType.UNIT_DAILY_SUMMARY.value,
                            data=asdict(UnitDailySummary(units=ranked)),
                            is_read=False,
                            is_processed=False,
                            user_uuid=user_uuid,
                        )
                    )
            except Exception:
                self.rollback()
                logging.exception(
                    "Failed to generate unit summary for user %s", user_uuid
                )
        return notifications

    def unit_error_counts(
        self, user: User, moment: datetime
    ) -> list[UnitErrorCount]:
        _, units = self.unit_repository.list(UnitQuery(creator_uuid=user.uuid))
        names = {unit.uuid: unit.name for unit, _nodes in units}
        counted = self.unit_log_repository.count_errors_by_unit(
            unit_uuids=list(names),
            levels=self.ALERT_LEVELS,
            since=moment - self.SCHEDULED_LOG_WINDOW,
            until=moment,
            limit=len(names),
        )
        counts = {item.unit_uuid: item.count for item in counted}
        return sorted(
            (
                UnitErrorCount(
                    unit_name=name, error_count=counts.get(unit_uuid, 0)
                )
                for unit_uuid, name in names.items()
            ),
            key=attrgetter("error_count"),
            reverse=True,
        )[: self.UNIT_SUMMARY_LIMIT]
