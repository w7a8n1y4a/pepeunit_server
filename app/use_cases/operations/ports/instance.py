import uuid as uuid_pkg
from typing import Protocol

from app.entities.instances.settings import InstanceSettings
from app.entities.operations.enums import OperationTaskType
from app.entities.operations.task import OperationTask


class InstanceSettingsStore(Protocol):
    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> InstanceSettings | None: ...

    def update(
        self, uuid: uuid_pkg.UUID, obj: InstanceSettings
    ) -> InstanceSettings: ...


class OperationTaskStore(Protocol):
    def create(self, obj: OperationTask) -> OperationTask: ...

    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> OperationTask | None: ...

    def get_latest_by_type(
        self, task_type: OperationTaskType
    ) -> OperationTask | None: ...

    def update(
        self, uuid: uuid_pkg.UUID, obj: OperationTask
    ) -> OperationTask: ...
