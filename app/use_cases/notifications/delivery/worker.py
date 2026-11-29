import logging

from app.entities.identity.enums import UserStatus
from app.use_cases.notifications.ports.delivery import (
    NotificationRenderer,
    NotificationStream,
    TelegramAlerts,
)
from app.use_cases.notifications.ports.storage import NotificationStore
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class DeliverPendingNotifications:
    def __init__(
        self,
        *,
        notification_repository: NotificationStore,
        renderer: NotificationRenderer,
        runtime: InstanceConfiguration,
        stream: NotificationStream,
        telegram: TelegramAlerts,
    ) -> None:
        self.notification_repository = notification_repository
        self.renderer = renderer
        self.runtime = runtime
        self.stream = stream
        self.telegram = telegram

    async def execute(self) -> int:
        pending = self.notification_repository.lock_unprocessed(
            self.runtime.get().pu_notification_data_pipe_alert_batch
        )
        ready = []
        telegram_alerts = []
        for notification, user, settings_row in pending:
            try:
                rendered = self.renderer.render(notification)
                notification.set_text(
                    rendered.small, rendered.table, rendered.body
                )
            except (KeyError, TypeError, ValueError) as err:
                logging.error(
                    f"Notification {notification.uuid} ({notification.type}) payload is invalid: {err}"
                )
            else:
                if (
                    user.status != UserStatus.BLOCKED.value
                    and settings_row.allows(notification.type)
                ):
                    ready.append(notification)
                    chat_id = user.telegram_private_chat_id
                    if (
                        settings_row.is_telegram_alert_enable
                        and user.status == UserStatus.ACTIVE
                        and chat_id is not None
                    ):
                        telegram_alerts.append((str(chat_id), rendered.small))
            notification.is_processed = True
        self.notification_repository.mark_processed(
            [notification for notification, user, _settings_row in pending]
        )
        for chat_id, text in telegram_alerts:
            self.telegram.enqueue(chat_id, text)
        if ready:
            await self.stream.publish(ready)
        return len(pending)
