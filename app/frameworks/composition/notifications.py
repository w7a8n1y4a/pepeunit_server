from collections.abc import Callable

from app.frameworks.settings.environment import runtime
from app.interface_adapters.inbound.presenters.notification_renderer import (
    PydanticNotificationRenderer,
)
from app.use_cases.notifications.delivery.reports import (
    GenerateScheduledNotifications,
)
from app.use_cases.notifications.delivery.resource_alerts import (
    NotifyResourceLimits,
)
from app.use_cases.notifications.delivery.retention import (
    DeleteExpiredDataPipeAlerts,
)
from app.use_cases.notifications.delivery.worker import (
    DeliverPendingNotifications,
)
from app.use_cases.notifications.inbox.checks import NotificationAvailability
from app.use_cases.notifications.inbox.messages import (
    ListNotifications,
    MarkAllNotificationsRead,
    MarkNotificationRead,
    ReadNotification,
)
from app.use_cases.notifications.inbox.preferences import (
    ChangeNotificationSettings,
    ReadNotificationSettings,
)
from app.use_cases.notifications.inbox.stream import SubscribeNotifications


class NotificationsComposition:
    def notifications_factories(self) -> dict[type, Callable[[], object]]:
        return {
            ListNotifications: self.make_list_notifications,
            SubscribeNotifications: self.make_subscribe_notifications,
            ReadNotification: self.make_read_notification,
            MarkNotificationRead: self.make_mark_notification_read,
            MarkAllNotificationsRead: self.make_mark_all_notifications_read,
            ReadNotificationSettings: self.make_read_notification_settings,
            ChangeNotificationSettings: self.make_change_notification_settings,
            NotificationAvailability: self.make_notification_availability,
            NotifyResourceLimits: self.make_notify_resource_limits,
            DeleteExpiredDataPipeAlerts: self.make_delete_expired_data_pipe_alerts,
            GenerateScheduledNotifications: self.make_generate_scheduled_notifications,
            DeliverPendingNotifications: self.make_deliver_pending_notifications,
        }

    def make_list_notifications(self) -> ListNotifications:
        return ListNotifications(
            identity=self.identity,
            notification_availability=self.resolve(NotificationAvailability),
            notification_repository=self.notification_repository,
        )

    def make_read_notification(self) -> ReadNotification:
        return ReadNotification(
            identity=self.identity,
            notification_availability=self.resolve(NotificationAvailability),
            notification_repository=self.notification_repository,
        )

    def make_subscribe_notifications(self) -> SubscribeNotifications:
        return SubscribeNotifications(
            identity=self.identity,
            notification_availability=self.resolve(NotificationAvailability),
            stream=self.processes.notification_stream,
        )

    def make_mark_notification_read(self) -> MarkNotificationRead:
        return MarkNotificationRead(
            identity=self.identity,
            notification_availability=self.resolve(NotificationAvailability),
            notification_repository=self.notification_repository,
        )

    def make_mark_all_notifications_read(self) -> MarkAllNotificationsRead:
        return MarkAllNotificationsRead(
            identity=self.identity,
            notification_availability=self.resolve(NotificationAvailability),
            notification_repository=self.notification_repository,
        )

    def make_read_notification_settings(self) -> ReadNotificationSettings:
        return ReadNotificationSettings(
            identity=self.identity,
            notification_availability=self.resolve(NotificationAvailability),
            notification_settings_repository=self.notification_settings_repository,
        )

    def make_change_notification_settings(self) -> ChangeNotificationSettings:
        return ChangeNotificationSettings(
            identity=self.identity,
            notification_availability=self.resolve(NotificationAvailability),
            notification_settings_repository=self.notification_settings_repository,
        )

    def make_notification_availability(self) -> NotificationAvailability:
        return NotificationAvailability(runtime=runtime)

    def make_notify_resource_limits(self) -> NotifyResourceLimits:
        return NotifyResourceLimits(
            notification_repository=self.notification_repository,
            notification_settings_repository=self.notification_settings_repository,
            user_repository=self.user_repository,
        )

    def make_delete_expired_data_pipe_alerts(
        self,
    ) -> DeleteExpiredDataPipeAlerts:
        return DeleteExpiredDataPipeAlerts(
            notification_repository=self.notification_repository
        )

    def make_generate_scheduled_notifications(
        self,
    ) -> GenerateScheduledNotifications:
        return GenerateScheduledNotifications(
            loki_repository=self.loki_repository,
            notification_repository=self.notification_repository,
            notification_settings_repository=self.notification_settings_repository,
            rollback=self.db.rollback,
            unit_log_repository=self.unit_log_repository,
            unit_repository=self.unit_repository,
        )

    def make_deliver_pending_notifications(
        self,
    ) -> DeliverPendingNotifications:
        return DeliverPendingNotifications(
            notification_repository=self.notification_repository,
            renderer=PydanticNotificationRenderer(runtime),
            runtime=runtime,
            stream=self.processes.notification_stream,
            telegram=self.processes.telegram_alerts,
        )
