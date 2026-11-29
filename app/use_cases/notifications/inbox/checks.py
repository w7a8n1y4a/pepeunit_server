from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import FeatureFlagError
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class NotificationAvailability:
    def __init__(self, *, runtime: InstanceConfiguration) -> None:
        self.runtime = runtime

    def is_notification_enable(self) -> None:
        if not self.runtime.get().pu_ff_notification_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
