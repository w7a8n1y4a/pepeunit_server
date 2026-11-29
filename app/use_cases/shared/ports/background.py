import uuid as uuid_pkg
from typing import Protocol

from app.entities.federation.peer import Peer
from app.use_cases.operations.shared.job import BackgroundJob


class JobDispatcher(Protocol):
    def schedule(
        self, task_uuid: uuid_pkg.UUID, job: BackgroundJob
    ) -> None: ...


class PeerCollectionSessions(Protocol):
    async def collect(self, uuid: uuid_pkg.UUID) -> Peer: ...


class InstanceRestarter(Protocol):
    def request_after_response(self) -> None: ...
