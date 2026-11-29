import uuid as uuid_pkg
from dataclasses import dataclass

from app.entities.identity.agent import Agent
from app.entities.operations.enums import OperationTaskType


@dataclass(frozen=True, slots=True, kw_only=True)
class BackgroundJob:
    operation: OperationTaskType
    subject_uuid: uuid_pkg.UUID | None = None
    jwt_token: str | None = None
    caller: Agent | None = None
