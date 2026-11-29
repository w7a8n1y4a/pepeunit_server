from dataclasses import dataclass


@dataclass(frozen=True, slots=True, kw_only=True)
class NotificationPreferencesChange:
    is_scheduled_alert_enable: bool | None = None
    scheduled_notification_time: str | None = None
    is_data_pipe_alert_enable: bool | None = None
    is_telegram_alert_enable: bool | None = None
