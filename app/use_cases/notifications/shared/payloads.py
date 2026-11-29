from dataclasses import dataclass

from app.entities.instances.enums import InstanceResourceMetric
from app.entities.operations.enums import OperationTaskStatus


@dataclass(frozen=True, slots=True, kw_only=True)
class BackendErrorGroup:
    count: int
    message: str


@dataclass(frozen=True, slots=True, kw_only=True)
class InstanceDailySummary:
    errors: list[BackendErrorGroup]


@dataclass(frozen=True, slots=True, kw_only=True)
class ResourceLimitReport:
    metrics: dict[InstanceResourceMetric, float]


@dataclass(frozen=True, slots=True, kw_only=True)
class UnitErrorCount:
    unit_name: str
    error_count: int


@dataclass(frozen=True, slots=True, kw_only=True)
class UnitDailySummary:
    units: list[UnitErrorCount]


@dataclass(frozen=True, slots=True, kw_only=True)
class OperationTaskReport:
    status: OperationTaskStatus
    start_datetime: str | None
    finish_datetime: str | None
    result: str | None
