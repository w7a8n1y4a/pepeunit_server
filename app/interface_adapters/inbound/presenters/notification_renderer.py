from app.entities.notifications.enums import NotificationType
from app.entities.notifications.notification import Notification
from app.interface_adapters.inbound.http.schemas.notifications.notification import (
    OPERATION_TASK_ALERTS,
    DataPipeAlertData,
    InstanceDailyStateData,
    InstanceResourceLimitData,
    UnitDailySummaryData,
)
from app.use_cases.notifications.ports.delivery import NotificationText
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class PydanticNotificationRenderer:
    PAYLOADS = {
        NotificationType.INSTANCE_DAILY_STATE: InstanceDailyStateData,
        NotificationType.INSTANCE_RESOURCE_LIMIT: InstanceResourceLimitData,
        NotificationType.UNIT_DAILY_SUMMARY: UnitDailySummaryData,
        NotificationType.DATA_PIPE_ALERT: DataPipeAlertData,
        **OPERATION_TASK_ALERTS,
    }

    def __init__(self, configuration: InstanceConfiguration) -> None:
        self.configuration = configuration

    def render(self, notification: Notification) -> NotificationText:
        schema = self.PAYLOADS[NotificationType(notification.type)]
        payload = schema.model_validate(notification.data)
        return NotificationText(
            small=payload.small_text(
                self.configuration.get().pu_notification_small_text_limit
            ),
            table=payload.table_text,
            body=payload.big_text,
        )
