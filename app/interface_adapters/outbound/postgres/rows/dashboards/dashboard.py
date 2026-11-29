import uuid as uuid_pkg
from datetime import datetime

from sqlalchemy import Column, ForeignKey, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID
from sqlmodel import Field, SQLModel


class DashboardRow(SQLModel, table=True):
    """
    Responsible for interaction with grafana, contains panels
    """

    __tablename__ = "dashboards"
    __table_args__ = (
        UniqueConstraint(
            "creator_uuid",
            "name",
            name="dashboards_creator_name_key",
        ),
    )

    uuid: uuid_pkg.UUID = Field(
        primary_key=True,
        nullable=False,
        index=True,
        default_factory=uuid_pkg.uuid4,
    )

    grafana_uuid: uuid_pkg.UUID = Field(
        nullable=False, default_factory=uuid_pkg.uuid4
    )
    name: str = Field(nullable=False)

    dashboard_url: str = Field(nullable=True)
    inc_last_version: int = Field(nullable=True)

    sync_status: str = Field(nullable=True)
    sync_error: str = Field(nullable=True)
    sync_last_datetime: datetime = Field(nullable=True)

    create_datetime: datetime = Field(nullable=False)

    creator_uuid: uuid_pkg.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True), ForeignKey("users.uuid", ondelete="CASCADE")
        )
    )
