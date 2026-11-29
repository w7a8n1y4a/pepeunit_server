from app.entities.identity.enums import AgentType, UserRole
from app.entities.operations.enums import OperationTaskType
from app.entities.operations.task import OperationTask
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.operations.shared.job import BackgroundJob
from app.use_cases.operations.tasks.scheduling import StartOperation


class ScheduleApiE2ETests:
    def __init__(
        self, *, identity: RequestIdentity, start_operation: StartOperation
    ) -> None:
        self.identity = identity
        self.start_operation = start_operation

    def execute(self) -> OperationTask:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.OWNER]
        )
        caller = self.identity.current_agent
        return self.start_operation.execute(
            BackgroundJob(
                operation=OperationTaskType.INTEGRATION_TESTS, caller=caller
            )
        )
