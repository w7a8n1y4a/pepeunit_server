from datetime import UTC, datetime, timedelta

from app.entities.notifications.enums import NotificationType
from app.use_cases.notifications.ports.storage import NotificationStore


class DeleteExpiredDataPipeAlerts:
    DATA_PIPE_ALERT_RETENTION = timedelta(days=90)

    DATA_PIPE_ALERT_CLEANUP_BATCH_SIZE = 1000

    def __init__(self, *, notification_repository: NotificationStore) -> None:
        self.notification_repository = notification_repository

    def execute(self) -> int:
        cutoff = datetime.now(UTC) - self.DATA_PIPE_ALERT_RETENTION
        batch_size = self.DATA_PIPE_ALERT_CLEANUP_BATCH_SIZE
        deleted = 0
        while True:
            count = self.notification_repository.delete_older_than(
                NotificationType.DATA_PIPE_ALERT, cutoff, batch_size
            )
            deleted += count
            if count < batch_size:
                return deleted
