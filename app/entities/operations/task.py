import uuid as uuid_pkg
from dataclasses import dataclass, field
from datetime import datetime

from app.entities.operations.enums import (
    OperationTaskStatus,
    OperationTaskType,
)


@dataclass(kw_only=True, eq=False)
class OperationTask:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    create_datetime: datetime
    start_datetime: datetime | None = None
    finish_datetime: datetime | None = None
    status: OperationTaskStatus = OperationTaskStatus.RUNNING
    result: str | None = None
    task_type: OperationTaskType
    creator_uuid: uuid_pkg.UUID

    def complete(
        self,
        status: OperationTaskStatus,
        result: str | None,
        finished_at: datetime,
    ) -> None:
        self.status = status
        self.result = result or None
        self.finish_datetime = finished_at
