from dataclasses import asdict
from datetime import datetime, timedelta

from app.entities.instances.enums import InstanceResourceMetric
from app.entities.notifications.enums import NotificationType
from app.entities.notifications.notification import Notification
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.notifications.ports.storage import (
    NotificationSettingsStore,
    NotificationStore,
)
from app.use_cases.notifications.shared.payloads import ResourceLimitReport
from app.use_cases.shared.validation.values import is_valid_object


class NotifyResourceLimits:
    RESOURCE_LIMIT_PERCENT = 90

    RESOURCE_ALERT_INTERVAL = timedelta(minutes=15)

    def __init__(
        self,
        *,
        notification_repository: NotificationStore,
        notification_settings_repository: NotificationSettingsStore,
        user_repository: UserStore,
    ) -> None:
        self.notification_repository = notification_repository
        self.notification_settings_repository = (
            notification_settings_repository
        )
        self.user_repository = user_repository

    def execute(
        self, metrics: dict[InstanceResourceMetric, float], moment: datetime
    ) -> None:
        exceeded = {
            metric: percent
            for metric, percent in metrics.items()
            if percent > self.RESOURCE_LIMIT_PERCENT
        }
        if not exceeded:
            return
        kind = NotificationType.INSTANCE_RESOURCE_LIMIT
        if self.notification_repository.has_recent(
            kind, moment - self.RESOURCE_ALERT_INTERVAL
        ):
            return
        owner = self.user_repository.get_owner()
        is_valid_object(owner, NotFoundEntity.USER)
        self.notification_settings_repository.get_or_create(owner.uuid)
        self.notification_repository.create(
            Notification(
                create_datetime=moment,
                type=kind.value,
                data=asdict(ResourceLimitReport(metrics=exceeded)),
                user_uuid=owner.uuid,
            )
        )
