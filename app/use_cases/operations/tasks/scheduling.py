from datetime import UTC, datetime, timedelta

from app.entities.identity.enums import AgentType
from app.entities.operations.enums import OperationTaskType
from app.entities.operations.task import OperationTask
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.operations.ports.instance import OperationTaskStore
from app.use_cases.operations.shared.job import BackgroundJob
from app.use_cases.operations.tasks.reports import WriteOperationReport
from app.use_cases.shared.errors import OperationTaskError
from app.use_cases.shared.ports.background import JobDispatcher
from app.use_cases.shared.utc import UtcInstant


class StartOperation:
    def __init__(
        self, *, create_operation: CreateOperation, dispatcher: JobDispatcher
    ) -> None:
        self.create_operation = create_operation
        self.dispatcher = dispatcher

    def execute(self, job: BackgroundJob) -> OperationTask:
        task = self.create_operation.execute(job.operation)
        self.dispatcher.schedule(task.uuid, job)
        return task


class CreateOperation:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        operation_task_repository: OperationTaskStore,
        write_operation_report: WriteOperationReport,
    ) -> None:
        self.identity = identity
        self.operation_task_repository = operation_task_repository
        self.write_operation_report = write_operation_report

    def execute(self, task_type: OperationTaskType) -> OperationTask:
        self.identity.authorization.check_access([AgentType.USER])
        started_at = datetime.now(UTC)
        task = self.operation_task_repository.create(
            OperationTask(
                creator_uuid=self.identity.current_agent.uuid,
                task_type=task_type,
                create_datetime=started_at,
                start_datetime=started_at,
            )
        )
        self.write_operation_report.execute(task)
        return task


class EnforceOperationCooldown:
    def __init__(
        self, *, operation_task_repository: OperationTaskStore
    ) -> None:
        self.operation_task_repository = operation_task_repository

    def execute(
        self, task_type: OperationTaskType, cooldown: timedelta
    ) -> None:
        latest_task = self.operation_task_repository.get_latest_by_type(
            task_type
        )
        if not latest_task:
            return
        delta = (
            datetime.now(UTC) - UtcInstant.aware(latest_task.create_datetime)
        ).total_seconds()
        if delta <= cooldown.total_seconds():
            msg = f"Operation {task_type.value} is not available, last run was {round(delta)} s ago, but it should have taken at least {round(cooldown.total_seconds())} s"
            raise OperationTaskError(
                msg, code=ErrorCode.OPERATION_TASK_COOLDOWN
            )
