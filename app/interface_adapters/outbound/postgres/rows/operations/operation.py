import uuid as uuid_pkg
from datetime import datetime

from sqlalchemy import Column, ForeignKey
from sqlalchemy.dialects.postgresql import UUID
from sqlmodel import Field, SQLModel

from app.entities.operations.enums import OperationTaskStatus


class OperationTaskRow(SQLModel, table=True):
    """Manual user operation task"""

    __tablename__ = "operation_tasks"

    uuid: uuid_pkg.UUID = Field(
        primary_key=True,
        nullable=False,
        index=True,
        default_factory=uuid_pkg.uuid4,
    )

    create_datetime: datetime = Field(nullable=False)

    start_datetime: datetime = Field(nullable=True)

    finish_datetime: datetime = Field(nullable=True)

    status: str = Field(
        nullable=False,
        default=OperationTaskStatus.RUNNING,
    )

    result: str = Field(nullable=True)

    task_type: str = Field(nullable=False)

    creator_uuid: uuid_pkg.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("users.uuid", ondelete="CASCADE"),
            nullable=False,
        ),
    )
