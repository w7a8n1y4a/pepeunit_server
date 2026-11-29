import asyncio
import logging
import threading
import uuid as uuid_pkg

from app.entities.federation.peer import Peer
from app.entities.operations.enums import (
    OperationTaskStatus,
    OperationTaskType,
)
from app.entities.shared.error_codes import ErrorCode
from app.frameworks.cli.api_e2e import ApiE2ERunner
from app.interface_adapters.inbound.scope import UseCaseProvider
from app.use_cases.devices.firmware.batch import UpdateUnitFleet
from app.use_cases.federation.collection.scan import RunPeerScan
from app.use_cases.federation.collection.worker import (
    CollectFederation,
    CollectPeer,
)
from app.use_cases.instances.publication.snapshot import PublishInstance
from app.use_cases.operations.shared.job import BackgroundJob
from app.use_cases.operations.tasks.lifecycle import (
    FailOperation,
    FinishOperation,
)
from app.use_cases.repositories.synchronization.fleet import (
    SynchronizeRepositoryFleet,
)
from app.use_cases.repositories.synchronization.worktree import (
    RunRepositorySync,
)
from app.use_cases.shared.errors import InstanceError


class BackgroundJobs:
    def __init__(self, composition: UseCaseProvider) -> None:
        super().__init__()
        self.composition = composition

    def schedule(self, task_uuid: uuid_pkg.UUID, job: BackgroundJob) -> None:
        threading.Thread(
            target=self.run, args=(task_uuid, job), daemon=True
        ).start()

    def run(self, task_uuid: uuid_pkg.UUID, job: BackgroundJob) -> None:
        asyncio.run(self.execute(task_uuid, job))

    async def execute(
        self, task_uuid: uuid_pkg.UUID, job: BackgroundJob
    ) -> None:
        try:
            result = await self.perform(job)
        except Exception as error:
            logging.exception("Failed operation task %s", task_uuid)
            with self.composition.open() as scope:
                scope.resolve(FailOperation).execute(task_uuid, error)
            return
        with self.composition.open() as scope:
            scope.resolve(FinishOperation).execute(
                task_uuid, OperationTaskStatus.SUCCESS, result
            )

    async def perform(self, job: BackgroundJob) -> str:
        match job.operation:
            case OperationTaskType.UPDATE_REPO if job.subject_uuid is not None:
                with self.composition.open(job.jwt_token) as scope:
                    return scope.resolve(RunRepositorySync).execute(
                        job.subject_uuid
                    )
            case OperationTaskType.UPDATE_ALL_REPOS:
                with self.composition.open() as scope:
                    return scope.resolve(SynchronizeRepositoryFleet).execute(
                        force=True
                    )
            case OperationTaskType.UPDATE_ALL_UNITS_FIRMWARE:
                with self.composition.open() as scope:
                    return scope.resolve(UpdateUnitFleet).execute()
            case OperationTaskType.SCAN_ALL_PEERS:
                with self.composition.open() as scope:
                    summary = await scope.resolve(CollectFederation).execute(
                        CollectFederation.SCAN_ALL_MAX_DELAY
                    )
                with self.composition.open() as scope:
                    scope.resolve(PublishInstance).execute()
                return summary
            case OperationTaskType.SCAN_PEER if job.subject_uuid is not None:
                with self.composition.open() as scope:
                    return await scope.resolve(RunPeerScan).execute(
                        job.subject_uuid
                    )
            case OperationTaskType.INTEGRATION_TESTS:
                with self.composition.open() as scope:
                    scope.resolve(PublishInstance).execute()
                status, log = ApiE2ERunner().run(job.caller)
                if status:
                    raise InstanceError(
                        log or "API E2E tests failed",
                        code=ErrorCode.INSTANCE_INTEGRATION_TESTS_FAILED,
                    )
                return log
            case _:
                msg = f"Unsupported background job {job.operation}"
                raise ValueError(msg)


class BackgroundPeerCollection:
    def __init__(self, composition: UseCaseProvider) -> None:
        super().__init__()
        self.composition = composition

    async def collect(self, uuid: uuid_pkg.UUID) -> Peer:
        with self.composition.open() as scope:
            return await scope.resolve(CollectPeer).execute(uuid)
