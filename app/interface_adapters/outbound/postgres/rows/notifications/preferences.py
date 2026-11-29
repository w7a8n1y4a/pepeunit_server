import uuid as uuid_pkg

from sqlalchemy import Column, ForeignKey
from sqlalchemy.dialects.postgresql import UUID
from sqlmodel import Field, SQLModel


class NotificationSettingsRow(SQLModel, table=True):
    """Per-user notification preferences, one row per user"""

    __tablename__ = "notification_settings"

    uuid: uuid_pkg.UUID = Field(
        primary_key=True,
        nullable=False,
        index=True,
        default_factory=uuid_pkg.uuid4,
    )

    user_uuid: uuid_pkg.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("users.uuid", ondelete="CASCADE"),
            nullable=False,
            unique=True,
        )
    )

    is_scheduled_alert_enable: bool = Field(nullable=False, default=True)

    scheduled_notification_time: str = Field(
        nullable=False,
        default="16:00",
        max_length=5,
    )

    is_data_pipe_alert_enable: bool = Field(nullable=False, default=True)

    is_telegram_alert_enable: bool = Field(nullable=False, default=True)
