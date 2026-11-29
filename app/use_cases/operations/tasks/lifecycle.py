import logging
import uuid as uuid_pkg
from datetime import UTC, datetime

from app.entities.operations.enums import (
    OperationTaskStatus,
    OperationTaskType,
)
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.operations.ports.instance import OperationTaskStore
from app.use_cases.operations.tasks.reports import WriteOperationReport
from app.use_cases.shared.errors import ApplicationError
from app.use_cases.shared.validation.values import is_valid_object


class FinishOperation:
    def __init__(
        self,
        *,
        operation_task_repository: OperationTaskStore,
        write_operation_report: WriteOperationReport,
    ) -> None:
        self.operation_task_repository = operation_task_repository
        self.write_operation_report = write_operation_report

    def execute(
        self,
        task_uuid: uuid_pkg.UUID,
        status: OperationTaskStatus,
        result: str | None,
    ) -> None:
        task = self.operation_task_repository.get(task_uuid)
        is_valid_object(task, NotFoundEntity.OPERATION_TASK)
        task.complete(status, result, datetime.now(UTC))
        task = self.operation_task_repository.update(task.uuid, task)
        try:
            self.write_operation_report.execute(task)
        except Exception:
            logging.exception(
                "Failed to record operation task alert %s", task.uuid
            )


class FailOperation:
    def __init__(self, *, finish_operation: FinishOperation) -> None:
        self.finish_operation = finish_operation

    def execute(self, task_uuid: uuid_pkg.UUID, error: Exception) -> None:
        message = (
            error.raw_message
            if isinstance(error, ApplicationError)
            else str(error)
        )
        self.finish_operation.execute(
            task_uuid,
            OperationTaskStatus.ERROR,
            message or type(error).__name__,
        )


class RecordInstanceStarted:
    def __init__(
        self,
        *,
        finish_operation: FinishOperation,
        operation_task_repository: OperationTaskStore,
    ) -> None:
        self.finish_operation = finish_operation
        self.operation_task_repository = operation_task_repository

    def execute(self) -> None:
        task = self.operation_task_repository.get_latest_by_type(
            OperationTaskType.REBOOT_INSTANCE
        )
        if task is not None and task.status == OperationTaskStatus.RUNNING:
            self.finish_operation.execute(
                task.uuid, OperationTaskStatus.SUCCESS, "Instance started"
            )
