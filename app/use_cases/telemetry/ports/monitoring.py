import builtins
import uuid as uuid_pkg
from datetime import datetime
from typing import Protocol

from app.entities.telemetry.data_pipe_contract import ProcessingPolicyType
from app.use_cases.instances.shared.resources import (
    InstanceResourceSample,
    LogporterUsage,
)
from app.use_cases.notifications.shared.payloads import BackendErrorGroup
from app.use_cases.shared.queries.filters import DataPipeQuery, UnitLogQuery
from app.use_cases.telemetry.logs.records import UnitErrorCount, UnitLog
from app.use_cases.telemetry.samples.aggregation import Aggregation
from app.use_cases.telemetry.samples.last_value import LastValue
from app.use_cases.telemetry.samples.n_records import NRecords
from app.use_cases.telemetry.samples.time_window import TimeWindow


class DataPipeSamples(Protocol):
    def bulk_create(
        self,
        policy: ProcessingPolicyType,
        data: list[TimeWindow | NRecords | Aggregation],
    ) -> None: ...

    def bulk_delete(self, uuids: builtins.list[uuid_pkg.UUID]) -> None: ...

    def delete_resource_windows(
        self, unit_io_uuids: list[uuid_pkg.UUID]
    ) -> None: ...

    def list(
        self, filters: DataPipeQuery
    ) -> tuple[int, list[NRecords | TimeWindow | Aggregation | LastValue]]: ...

    def list_resource_windows(
        self, unit_io_uuid: uuid_pkg.UUID, now: datetime
    ) -> list[tuple[datetime, datetime, int, int, int]]: ...


class UnitLogs(Protocol):
    def count_errors_by_unit(
        self,
        unit_uuids: list[uuid_pkg.UUID],
        levels: list[str],
        since: datetime,
        until: datetime,
        limit: int = 10,
    ) -> list[UnitErrorCount]: ...

    def delete(self, uuid: uuid_pkg.UUID) -> None: ...

    def list(self, filters: UnitLogQuery) -> tuple[int, list[UnitLog]]: ...


class ResourceSamples(Protocol):
    def database_sizes(self) -> tuple[int, int]: ...

    def insert(self, sample: InstanceResourceSample) -> None: ...

    def list_samples(
        self, start: datetime, end: datetime
    ) -> list[InstanceResourceSample]: ...

    def network_traffic(
        self, start: datetime, end: datetime
    ) -> tuple[int, int]: ...


class ResourceMonitor(Protocol):
    def sample(self, moment: datetime) -> LogporterUsage | None: ...


class BackendLogs(Protocol):
    def backend_error_groups(
        self, limit: int = 3
    ) -> list[BackendErrorGroup]: ...
