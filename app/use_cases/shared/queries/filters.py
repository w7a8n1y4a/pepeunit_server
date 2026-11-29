import datetime as dt
import uuid as uuid_pkg
from collections.abc import Sequence
from dataclasses import dataclass, field

from app.entities.dashboards.enums import DatasourceFormat
from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.federation.enums import PeerTrustStatus
from app.entities.identity.enums import (
    PermissionEntities,
    UserRole,
    UserStatus,
)
from app.entities.notifications.enums import NotificationType
from app.entities.operations.enums import (
    OperationTaskStatus,
    OperationTaskType,
)
from app.entities.shared.enums import OrderByDate, OrderByText, VisibilityLevel
from app.entities.telemetry.data_pipe_contract import (
    AggregationFunctions,
    ProcessingPolicyType,
)
from app.entities.telemetry.enums import LogLevel


@dataclass(kw_only=True)
class PageRequest:
    offset: int = 0
    limit: int | None = None

    def paginate[T](self, items: Sequence[T]) -> tuple[int, list[T]]:
        end = None if self.limit is None else self.offset + self.limit
        return len(items), list(items[self.offset : end])


@dataclass(kw_only=True)
class DatasourceQuery(PageRequest):
    format: DatasourceFormat
    start_agg_datetime: dt.datetime | None = None
    end_agg_datetime: dt.datetime | None = None
    start_create_datetime: dt.datetime | None = None
    end_create_datetime: dt.datetime | None = None
    relative_time: str | None = None
    order_by_create_date: OrderByDate | None = OrderByDate.desc


@dataclass(kw_only=True)
class DashboardQuery(PageRequest):
    search_string: str | None = None
    order_by_create_date: OrderByDate | None = OrderByDate.desc


@dataclass(kw_only=True)
class DashboardPanelQuery(PageRequest):
    dashboard_uuid: uuid_pkg.UUID | None = None
    search_string: str | None = None
    order_by_create_date: OrderByDate | None = OrderByDate.desc


@dataclass(kw_only=True)
class NotificationQuery(PageRequest):
    is_read: bool | None = None
    type: list[str] | None = field(
        default_factory=lambda: [item.value for item in NotificationType]
    )


@dataclass(kw_only=True)
class OperationTaskQuery(PageRequest):
    creator_uuid: uuid_pkg.UUID | None = None
    status: list[str] | None = field(
        default_factory=lambda: [item.value for item in OperationTaskStatus]
    )
    task_type: list[str] | None = field(
        default_factory=lambda: [item.value for item in OperationTaskType]
    )


@dataclass(kw_only=True)
class PeerQuery(PageRequest):
    trust_status: list[str] | None = field(
        default_factory=lambda: [item.value for item in PeerTrustStatus]
    )


@dataclass(kw_only=True)
class PermissionQuery(PageRequest):
    resource_uuid: uuid_pkg.UUID
    resource_type: PermissionEntities
    agent_type: PermissionEntities | None = None


@dataclass(kw_only=True)
class RepoQuery(PageRequest):
    uuids: list[uuid_pkg.UUID] | None = field(default_factory=list)
    creator_uuid: uuid_pkg.UUID | None = None
    search_string: str | None = None
    is_public_repository: bool | None = None
    is_have_front_unit_yml: bool | None = None
    order_by_create_date: OrderByDate | None = OrderByDate.desc
    order_by_last_update: OrderByDate | None = OrderByDate.desc
    order_by_repository_url: OrderByText | None = None


@dataclass(kw_only=True)
class UnitQuery(PageRequest):
    uuids: list[uuid_pkg.UUID] | None = field(default_factory=list)
    creator_uuid: uuid_pkg.UUID | None = None
    repo_uuid: uuid_pkg.UUID | None = None
    search_string: str | None = None
    is_auto_update_unit: bool | None = None
    visibility_level: list[str] | None = field(
        default_factory=lambda: [item.value for item in VisibilityLevel]
    )
    order_by_unit_name: OrderByText | None = OrderByText.asc
    order_by_create_date: OrderByDate | None = OrderByDate.desc
    order_by_last_update: OrderByDate | None = OrderByDate.desc
    unit_io_input_uuid: uuid_pkg.UUID | None = None
    unit_io_type: list[str] | None = field(
        default_factory=lambda: [item.value for item in UnitIOTypeEnum]
    )
    unit_io_uuids: list[uuid_pkg.UUID] | None = field(default_factory=list)


@dataclass(kw_only=True)
class UnitLogQuery(PageRequest):
    uuid: uuid_pkg.UUID
    level: list[str] | None = field(
        default_factory=lambda: [item.value for item in LogLevel]
    )
    order_by_create_date: OrderByDate | None = OrderByDate.desc


@dataclass(kw_only=True)
class UnitGroupQuery(PageRequest):
    uuids: list[uuid_pkg.UUID] | None = field(default_factory=list)
    search_string: str | None = None
    unit_uuid: uuid_pkg.UUID | None = None
    order_by_group_name: OrderByText | None = OrderByText.asc
    order_by_create_date: OrderByDate | None = OrderByDate.desc


@dataclass(kw_only=True)
class UnitGroupMemberQuery(PageRequest):
    search_string: str | None = None
    order_by_unit_name: OrderByText | None = OrderByText.asc


@dataclass(kw_only=True)
class UnitIOQuery(PageRequest):
    uuids: list[uuid_pkg.UUID] | None = field(default_factory=list)
    unit_uuid: uuid_pkg.UUID | None = None
    search_string: str | None = None
    type: list[str] | None = field(
        default_factory=lambda: [item.value for item in UnitIOTypeEnum]
    )
    visibility_level: list[str] | None = field(
        default_factory=lambda: [item.value for item in VisibilityLevel]
    )
    order_by_create_date: OrderByDate | None = OrderByDate.desc
    output_uuid: uuid_pkg.UUID | None = None


@dataclass(kw_only=True)
class DataPipeQuery(PageRequest):
    uuid: uuid_pkg.UUID
    type: ProcessingPolicyType
    search_string: str | None = None
    aggregation_type: list[str] | None = field(
        default_factory=lambda: [item.value for item in AggregationFunctions]
    )
    time_window_size: int | None = None
    start_agg_window_datetime: dt.datetime | None = None
    end_agg_window_datetime: dt.datetime | None = None
    start_create_datetime: dt.datetime | None = None
    end_create_datetime: dt.datetime | None = None
    relative_time: str | None = None
    order_by_create_date: OrderByDate | None = OrderByDate.desc


@dataclass(kw_only=True)
class UserQuery(PageRequest):
    uuids: list[uuid_pkg.UUID] | None = field(default_factory=list)
    search_string: str | None = None
    role: list[str] | None = field(
        default_factory=lambda: [item.value for item in UserRole]
    )
    status: list[str] | None = field(
        default_factory=lambda: [item.value for item in UserStatus]
    )
    order_by_create_date: OrderByDate | None = OrderByDate.desc


@dataclass(kw_only=True)
class CommitQuery(PageRequest):
    repo_branch: str
    only_tag: bool = False
    search_string: str | None = None
