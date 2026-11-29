from collections.abc import AsyncGenerator

from app.entities.identity.enums import AgentType
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.notifications.inbox.checks import NotificationAvailability
from app.use_cases.notifications.ports.delivery import NotificationStream
from app.use_cases.notifications.shared.results import NotificationMessage
from app.use_cases.shared.errors import NoAccessError


class SubscribeNotifications:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        notification_availability: NotificationAvailability,
        stream: NotificationStream,
    ) -> None:
        self.identity = identity
        self.notification_availability = notification_availability
        self.stream = stream

    def execute(self) -> AsyncGenerator[NotificationMessage | None]:
        self.notification_availability.is_notification_enable()
        if self.identity.current_agent.type == AgentType.BOT:
            msg = "Notification access not allowed"
            raise NoAccessError(
                msg, code=ErrorCode.ACCESS_NOTIFICATION_NOT_ALLOWED
            )
        self.identity.authorization.check_access([AgentType.USER])
        return self.stream.subscribe(self.identity.current_agent.uuid)
