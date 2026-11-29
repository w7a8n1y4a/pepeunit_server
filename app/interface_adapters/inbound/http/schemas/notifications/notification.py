import re
import uuid as uuid_pkg
from dataclasses import dataclass
from datetime import datetime
from typing import ClassVar

from fastapi import Query
from pydantic import BaseModel, field_validator

from app.entities.instances.enums import InstanceResourceMetric
from app.entities.notifications.enums import NotificationType
from app.entities.operations.enums import (
    OperationTaskStatus,
    OperationTaskType,
)
from app.entities.shared.error_codes import ErrorCode
from app.entities.telemetry.data_pipe_contract import (
    FilterTypeValueFiltering,
    FilterTypeValueThreshold,
)
from app.interface_adapters.inbound.http.schemas.common.pagination import (
    BasePaginationRestMixin,
)
from app.interface_adapters.inbound.presenters.monospace_table import (
    MonospaceTable,
)
from app.interface_adapters.inbound.presenters.telemetry_display import (
    TimestampDisplay,
)
from app.interface_adapters.shared.notification_message import (
    NotificationMessageData,
)
from app.interface_adapters.shared.validation_codes import (
    PydanticValidationCodes,
)
from app.use_cases.operations.shared.e2e_results import IntegrationTestsStats
from app.use_cases.shared.queries.filters import NotificationQuery


class NotificationContent(BaseModel):
    """small_text is the row, table_text is the table, big_text is a raw log."""

    @staticmethod
    def short_line(value: str, limit: int) -> str:
        """One line, cut to the configured list length. The rest stays in the table."""
        return " ".join(value.split())[:limit]

    def small_text(self, _limit: int) -> str:
        raise NotImplementedError

    @property
    def table_text(self) -> str:
        raise NotImplementedError

    @property
    def big_text(self) -> str | None:
        return None


class InstanceError(BaseModel):
    count: int
    message: str


class InstanceDailyStateData(NotificationContent):
    errors: list[InstanceError]

    def small_text(self, _limit: int) -> str:
        total = sum(error.count for error in self.errors)
        noun = "error" if total == 1 else "errors"
        return f"Instance has {total} {noun}"

    @property
    def table_text(self) -> str:
        table = [
            ["Count", "Message"],
            *[[error.count, error.message or "-"] for error in self.errors],
        ]
        return MonospaceTable.render(
            table, "Instance daily summary", lengths=[8, 40]
        )


class InstanceResourceLimitData(NotificationContent):
    metrics: dict[InstanceResourceMetric, float]

    def small_text(self, limit: int) -> str:
        return self.short_line(
            ", ".join(
                f"{metric.value} {percent:.1f}%"
                for metric, percent in self.metrics.items()
            ),
            limit,
        )

    @property
    def table_text(self) -> str:
        rows = [
            [metric.value, f"{percent:.1f}%"]
            for metric, percent in self.metrics.items()
        ]
        return MonospaceTable.render(
            [["Resource", "Usage"], *rows], "Instance resource limits"
        )


class UnitErrorCount(BaseModel):
    unit_name: str
    error_count: int


class UnitDailySummaryData(NotificationContent):
    units: list[UnitErrorCount]

    def small_text(self, _limit: int) -> str:
        total = sum(unit.error_count for unit in self.units)
        noun = "error" if total == 1 else "errors"
        return f"Unit has {total} {noun}"

    @property
    def table_text(self) -> str:
        rows = [[unit.unit_name, unit.error_count] for unit in self.units] or [
            ["-", "0"]
        ]
        return MonospaceTable.render(
            [["Unit name", "Errors"], *rows], "Unit daily summary"
        )


class DataPipeAlertData(NotificationContent):
    value: str | int | float
    topic_name: str | None = None
    unit_io_uuid: uuid_pkg.UUID | None = None
    unit_uuid: uuid_pkg.UUID | None = None
    unit_name: str | None = None
    type_value_filtering: FilterTypeValueFiltering | None = None
    filtering_values: list[str | int | float] | None = None
    type_value_threshold: FilterTypeValueThreshold | None = None
    threshold_min: float | None = None
    threshold_max: float | None = None

    def listed(self, values: list[str | int | float]) -> str:
        return ", ".join(
            item if isinstance(item, str) else f"{item:g}" for item in values
        )

    def checks(self) -> list[str]:
        checks = []
        if self.type_value_threshold == FilterTypeValueThreshold.MIN:
            checks.append(f">= {self.threshold_min:g}")
        elif self.type_value_threshold == FilterTypeValueThreshold.MAX:
            checks.append(f"<= {self.threshold_max:g}")
        elif self.type_value_threshold == FilterTypeValueThreshold.RANGE:
            checks.append(
                f"∈ [{self.threshold_min:g}, {self.threshold_max:g}]"
            )
        if self.type_value_filtering is not None:
            values = self.listed(self.filtering_values)
            if self.type_value_filtering == FilterTypeValueFiltering.WHITELIST:
                checks.append(f"is {values}")
            elif (
                self.type_value_filtering == FilterTypeValueFiltering.BLACKLIST
            ):
                checks.append(f"not is {values}")
        if not checks:
            checks.append("any")
        return checks

    def shown_value(self) -> str:
        if isinstance(self.value, float):
            return f"{self.value:g}"
        return str(self.value)

    def small_text(self, limit: int) -> str:
        check = ", ".join(self.checks()) or "-"
        name = self.unit_name or "-"
        return self.short_line(f"{name}: {self.shown_value()} {check}", limit)

    @property
    def table_text(self) -> str:
        topic = self.topic_name or self.unit_io_uuid or "-"
        checks = self.checks()
        return MonospaceTable.render(
            [
                ["Unit", self.unit_name or "-"],
                ["Topic", topic],
                ["Value", self.value],
                ["Check", ", ".join(checks) or "-"],
            ],
            "Data pipe alert",
            lengths=[8, 40],
        )


class OperationTaskAlertData(NotificationContent):
    """Shared body of an operation-task alert.

    The notification type is the task type. Subclasses only add what
    that particular task shows beyond the short table.
    """

    task_type: ClassVar[OperationTaskType]
    status: OperationTaskStatus
    start_datetime: datetime | None = None
    finish_datetime: datetime | None = None
    result: str | None = None
    _TITLE_SPLIT: ClassVar[re.Pattern[str]] = re.compile(
        r"(?<=[a-z])(?=[A-Z])"
    )

    @property
    def title(self) -> str:
        return self._TITLE_SPLIT.sub(" ", self.task_type.value)

    def result_line(self) -> str | None:
        if not self.result:
            return None
        return " ".join(
            IntegrationTestsStats.get_result_text(self.result).split()
        )

    def brief_result(self) -> str | None:
        """The result line, unless it is a raw log. That log is big_text."""
        if not self.result:
            return None
        summary = IntegrationTestsStats.from_result(self.result).to_text()
        if summary:
            return " ".join(summary.split())
        if "\n" not in self.result:
            return " ".join(self.result.split())
        return None

    def small_text(self, limit: int) -> str:
        detail = self.brief_result() or self.status.value
        return self.short_line(f"{self.task_type.value}: {detail}", limit)

    @property
    def table_text(self) -> str:
        rows = [
            ["Status", self.status.value],
            ["Started", TimestampDisplay.format_datetime(self.start_datetime)],
            [
                "Finished",
                TimestampDisplay.format_datetime(self.finish_datetime),
            ],
        ]
        line = self.result_line()
        if line:
            rows.append(["Result", line])
        return MonospaceTable.render(rows, self.title, lengths=[10, 32])


class IntegrationTestsAlertData(OperationTaskAlertData):
    """The full test log stays readable. Admins debug the instance from it."""

    task_type: ClassVar[OperationTaskType] = (
        OperationTaskType.INTEGRATION_TESTS
    )

    @property
    def big_text(self) -> str | None:
        return self.result or None


class ScanAllPeersAlertData(OperationTaskAlertData):
    task_type: ClassVar[OperationTaskType] = OperationTaskType.SCAN_ALL_PEERS


class ScanPeerAlertData(OperationTaskAlertData):
    task_type: ClassVar[OperationTaskType] = OperationTaskType.SCAN_PEER


class UpdateAllReposAlertData(OperationTaskAlertData):
    task_type: ClassVar[OperationTaskType] = OperationTaskType.UPDATE_ALL_REPOS


class UpdateRepoAlertData(OperationTaskAlertData):
    task_type: ClassVar[OperationTaskType] = OperationTaskType.UPDATE_REPO


class UpdateUnitsFirmwareAlertData(OperationTaskAlertData):
    task_type: ClassVar[OperationTaskType] = (
        OperationTaskType.UPDATE_UNITS_FIRMWARE
    )


class UpdateAllUnitsFirmwareAlertData(OperationTaskAlertData):
    task_type: ClassVar[OperationTaskType] = (
        OperationTaskType.UPDATE_ALL_UNITS_FIRMWARE
    )


class RebootInstanceAlertData(OperationTaskAlertData):
    task_type: ClassVar[OperationTaskType] = OperationTaskType.REBOOT_INSTANCE


OPERATION_TASK_ALERTS: dict[NotificationType, type[OperationTaskAlertData]] = {
    NotificationType.INTEGRATION_TESTS: IntegrationTestsAlertData,
    NotificationType.SCAN_ALL_PEERS: ScanAllPeersAlertData,
    NotificationType.SCAN_PEER: ScanPeerAlertData,
    NotificationType.UPDATE_ALL_REPOS: UpdateAllReposAlertData,
    NotificationType.UPDATE_REPO: UpdateRepoAlertData,
    NotificationType.UPDATE_UNITS_FIRMWARE: UpdateUnitsFirmwareAlertData,
    NotificationType.UPDATE_ALL_UNITS_FIRMWARE: (
        UpdateAllUnitsFirmwareAlertData
    ),
    NotificationType.REBOOT_INSTANCE: RebootInstanceAlertData,
}


class NotificationRead(NotificationMessageData):
    pass


class NotificationsResult(BaseModel):
    count: int
    notifications: list[NotificationRead]


class NotificationSettingsRead(BaseModel):
    uuid: uuid_pkg.UUID
    user_uuid: uuid_pkg.UUID
    is_scheduled_alert_enable: bool
    scheduled_notification_time: str
    is_data_pipe_alert_enable: bool
    is_telegram_alert_enable: bool


class NotificationSettingsUpdate(BaseModel):
    is_scheduled_alert_enable: bool | None = None
    scheduled_notification_time: str | None = None
    is_data_pipe_alert_enable: bool | None = None
    is_telegram_alert_enable: bool | None = None

    @field_validator("scheduled_notification_time")
    @classmethod
    def validate_time(cls, value: str | None) -> str | None:
        if value is None or re.fullmatch(r"^([01]\d|2[0-3]):[0-5]\d$", value):
            return value
        msg = "scheduled_notification_time must be HH:MM in UTC"
        raise PydanticValidationCodes.coded(
            ErrorCode.NOTIFICATION_TIME_INVALID, msg
        )


@dataclass
class NotificationFilter(BasePaginationRestMixin[NotificationQuery]):
    QUERY_TYPE = NotificationQuery

    is_read: bool | None = None
    type: list[str] | None = Query([item.value for item in NotificationType])
