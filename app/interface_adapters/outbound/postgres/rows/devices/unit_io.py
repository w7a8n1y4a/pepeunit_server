import uuid as uuid_pkg
from datetime import datetime

from sqlalchemy import Column, ForeignKey, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID
from sqlmodel import Field, SQLModel

from app.entities.shared.enums import VisibilityLevel
from app.entities.telemetry.data_pipe_contract import DataPipeStatus


class UnitIORow(SQLModel, table=True):
    """
    Representation of the state of an input or output Unit topic
    """

    __tablename__ = "units_io"
    __table_args__ = (
        UniqueConstraint(
            "unit_uuid", "topic_name", name="units_io_unit_topic_key"
        ),
    )

    uuid: uuid_pkg.UUID = Field(
        primary_key=True,
        nullable=False,
        index=True,
        default_factory=uuid_pkg.uuid4,
    )

    type: str = Field(nullable=False)

    visibility_level: str = Field(
        nullable=False, default=VisibilityLevel.PUBLIC
    )
    is_rewritable_input: bool = Field(nullable=False, default=False)

    max_connections: int = Field(nullable=False, default=10)

    topic_name: str = Field(nullable=False)
    create_datetime: datetime = Field(nullable=False)

    state: str = Field(nullable=True)
    last_message_error: str | None = Field(default=None, nullable=True)
    last_update_datetime: datetime = Field(nullable=False)

    is_data_pipe_active: bool = Field(nullable=False, default=False)
    data_pipe_yml: str = Field(nullable=True)
    data_pipe_status: str = Field(
        nullable=True, default=DataPipeStatus.INACTIVE
    )
    data_pipe_error: str = Field(nullable=True)

    creator_uuid: uuid_pkg.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True), ForeignKey("users.uuid", ondelete="CASCADE")
        )
    )
    unit_uuid: uuid_pkg.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True), ForeignKey("units.uuid", ondelete="CASCADE")
        )
    )
