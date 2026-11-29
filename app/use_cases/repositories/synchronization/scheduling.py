import uuid as uuid_pkg

from app.entities.identity.enums import AgentType, UserRole
from app.entities.operations.enums import OperationTaskType
from app.entities.operations.task import OperationTask
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.tokens import AgentTokens
from app.use_cases.operations.shared.job import BackgroundJob
from app.use_cases.operations.tasks.scheduling import StartOperation
from app.use_cases.repositories.catalog.queries import ReadRepository


class ScheduleRepositorySync:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        read_repository: ReadRepository,
        start_operation: StartOperation,
        tokens: AgentTokens,
    ) -> None:
        self.identity = identity
        self.read_repository = read_repository
        self.start_operation = start_operation
        self.tokens = tokens

    def execute(self, uuid: uuid_pkg.UUID) -> OperationTask:
        repo = self.read_repository.execute(uuid)
        self.identity.authorization.check_repo_access(repo)
        jwt_token = self.tokens.issue(self.identity.current_agent)
        return self.start_operation.execute(
            BackgroundJob(
                operation=OperationTaskType.UPDATE_REPO,
                subject_uuid=uuid,
                jwt_token=jwt_token,
            )
        )


class ScheduleRepositoryFleetSync:
    def __init__(
        self, *, identity: RequestIdentity, start_operation: StartOperation
    ) -> None:
        self.identity = identity
        self.start_operation = start_operation

    def execute(self) -> OperationTask:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.ADMIN]
        )
        return self.start_operation.execute(
            BackgroundJob(operation=OperationTaskType.UPDATE_ALL_REPOS)
        )
