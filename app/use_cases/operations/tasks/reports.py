from dataclasses import asdict
from datetime import UTC, datetime

from app.entities.notifications.enums import NotificationType
from app.entities.notifications.notification import Notification
from app.entities.operations.task import OperationTask
from app.use_cases.notifications.ports.storage import NotificationStore
from app.use_cases.notifications.shared.payloads import OperationTaskReport
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class WriteOperationReport:
    def __init__(
        self,
        *,
        notification_repository: NotificationStore,
        runtime: InstanceConfiguration,
    ) -> None:
        self.notification_repository = notification_repository
        self.runtime = runtime

    def execute(self, task: OperationTask) -> None:
        if not self.runtime.get().pu_ff_notification_enable:
            return
        kind = NotificationType(task.task_type)
        self.notification_repository.create(
            Notification(
                create_datetime=datetime.now(UTC),
                type=kind,
                data=asdict(
                    OperationTaskReport(
                        status=task.status,
                        start_datetime=task.start_datetime.isoformat()
                        if task.start_datetime
                        else None,
                        finish_datetime=task.finish_datetime.isoformat()
                        if task.finish_datetime
                        else None,
                        result=task.result,
                    )
                ),
                user_uuid=task.creator_uuid,
            )
        )
