import uuid as uuid_pkg
from datetime import datetime
from typing import Any

from sqlalchemy import Column, ForeignKey, Index, String, Text
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlmodel import Field, SQLModel


class NotificationRow(SQLModel, table=True):
    """Notification of one user"""

    __tablename__ = "notifications"
    __table_args__ = (
        Index(
            "ix_notifications_type_create_datetime", "type", "create_datetime"
        ),
    )

    uuid: uuid_pkg.UUID = Field(
        primary_key=True,
        nullable=False,
        index=True,
        default_factory=uuid_pkg.uuid4,
    )

    create_datetime: datetime = Field(nullable=False)

    type: str = Field(nullable=False)

    data: dict[str, Any] = Field(
        default_factory=dict,
        sa_column=Column(JSONB, nullable=False),
    )

    is_read: bool = Field(nullable=False, default=False)

    read_datetime: datetime = Field(nullable=True)

    small_text: str | None = Field(
        default=None,
        max_length=96,
        sa_column=Column(String(96), nullable=True),
    )

    table_text: str | None = Field(
        default=None,
        sa_column=Column(Text, nullable=True),
    )

    big_text: str | None = Field(
        default=None,
        sa_column=Column(Text, nullable=True),
    )

    is_processed: bool = Field(default=False, nullable=False, index=True)

    user_uuid: uuid_pkg.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("users.uuid", ondelete="CASCADE"),
            nullable=False,
            index=True,
        )
    )
