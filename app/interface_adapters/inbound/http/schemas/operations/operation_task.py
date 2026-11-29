import uuid as uuid_pkg
from dataclasses import dataclass

from fastapi import Query
from pydantic import BaseModel

from app.entities.operations.enums import (
    OperationTaskStatus,
    OperationTaskType,
)
from app.interface_adapters.inbound.http.schemas.common.pagination import (
    BasePaginationRestMixin,
)
from app.use_cases.shared.queries.filters import OperationTaskQuery


class OperationTaskCreate(BaseModel):
    task_type: OperationTaskType


@dataclass
class OperationTaskFilter(BasePaginationRestMixin[OperationTaskQuery]):
    QUERY_TYPE = OperationTaskQuery

    creator_uuid: uuid_pkg.UUID | None = None

    status: list[str] | None = Query(
        [item.value for item in OperationTaskStatus]
    )
    task_type: list[str] | None = Query(
        [item.value for item in OperationTaskType]
    )
