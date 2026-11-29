import uuid as uuid_pkg
from dataclasses import dataclass
from datetime import datetime

from fastapi import Query
from pydantic import BaseModel, root_validator

from app.entities.devices.enums import (
    UnitFirmwareUpdateStatus,
    UnitIOTypeEnum,
    UnitSchemaWarningKind,
)
from app.entities.devices.manifest.contract import FieldType
from app.entities.devices.unit import Unit
from app.entities.shared.enums import OrderByDate, OrderByText, VisibilityLevel
from app.entities.telemetry.enums import LogLevel
from app.interface_adapters.inbound.http.schemas.common.pagination import (
    BasePaginationRestMixin,
)
from app.interface_adapters.inbound.http.schemas.devices.io_views import (
    UnitIORead,
)
from app.use_cases.shared.queries.filters import UnitLogQuery, UnitQuery


class UnitStateRead(BaseModel):
    ifconfig: list = []
    millis: float | None = None
    mem_free: float | None = None
    mem_alloc: float | None = None
    freq: float | None = None
    statvfs: list = []
    pu_commit_version: str | None = None

    @root_validator(pre=True)
    def check_types(cls, values):
        annotations = cls.__annotations__
        for field, expected_type in annotations.items():
            value = values.get(field, None)
            if isinstance(value, int):
                try:
                    value = float(value)
                    values[field] = value
                except ValueError, TypeError:
                    value = None
                    values[field] = value

            if not isinstance(value, expected_type):
                values[field] = [] if expected_type is list else None
        return values


class UnitRead(BaseModel):
    uuid: uuid_pkg.UUID
    icon_uuid: uuid_pkg.UUID
    visibility_level: VisibilityLevel

    name: str
    create_datetime: datetime

    is_auto_update_unit: bool
    is_compilable_unit: bool
    is_only_tag_update: bool

    target_firmware_platform: str | None = None

    target_branch: str
    target_commit: str | None = None

    unit_state: UnitStateRead | None = None
    current_commit_version: str | None = None

    last_update_datetime: datetime

    creator_uuid: uuid_pkg.UUID
    repo_uuid: uuid_pkg.UUID

    firmware_update_status: UnitFirmwareUpdateStatus | None = None
    firmware_update_error: str | None = None
    last_firmware_update_datetime: datetime | None = None

    unit_ios: list[UnitIORead] = []

    @classmethod
    def from_unit(
        cls, unit: Unit, unit_ios: list[UnitIORead] | None = None
    ) -> UnitRead:
        result = cls.model_validate(unit, from_attributes=True)
        if unit.is_auto_update_unit:
            result.target_commit = None
        if unit_ios is not None:
            result.unit_ios = unit_ios
        return result


class UnitsResult(BaseModel):
    count: int
    units: list[UnitRead]


class UnitLogRead(BaseModel):
    uuid: uuid_pkg.UUID
    level: LogLevel
    unit_uuid: uuid_pkg.UUID
    text: str
    create_datetime: datetime
    expiration_datetime: datetime


class UnitLogsResult(BaseModel):
    count: int
    unit_logs: list[UnitLogRead]


class SelectedVersionRead(BaseModel):
    commit: str
    tag: str | None = None


class UnitSchemaWarningRead(BaseModel):
    kind: UnitSchemaWarningKind
    path: tuple[str, ...]
    before_type: FieldType | None = None
    after_type: FieldType | None = None


class UnitUpdatePreviewRead(BaseModel):
    selected_commit: str
    target_commit: str
    warnings: list[UnitSchemaWarningRead]


class UnitCreate(BaseModel):
    repo_uuid: uuid_pkg.UUID

    visibility_level: VisibilityLevel
    name: str

    target_branch: str
    is_compilable_unit: bool = False
    is_auto_update_unit: bool = True
    is_only_tag_update: bool = True

    target_firmware_platform: str | None = None
    target_commit: str | None = None


class UnitUpdate(BaseModel):
    visibility_level: VisibilityLevel | None = None
    name: str | None = None

    target_branch: str | None = None
    is_compilable_unit: bool | None = None
    is_auto_update_unit: bool | None = None
    is_only_tag_update: bool | None = None

    target_firmware_platform: str | None = None
    target_commit: str | None = None


@dataclass
class UnitFilter(BasePaginationRestMixin[UnitQuery]):
    QUERY_TYPE = UnitQuery

    uuids: list[uuid_pkg.UUID] | None = Query([])

    creator_uuid: uuid_pkg.UUID | None = None
    repo_uuid: uuid_pkg.UUID | None = None

    search_string: str | None = None

    is_auto_update_unit: bool | None = None

    visibility_level: list[str] | None = Query(
        [item.value for item in VisibilityLevel]
    )

    order_by_unit_name: OrderByText | None = OrderByText.asc
    order_by_create_date: OrderByDate | None = OrderByDate.desc
    order_by_last_update: OrderByDate | None = OrderByDate.desc

    unit_io_input_uuid: uuid_pkg.UUID | None = None

    unit_io_type: list[str] | None = Query(
        [item.value for item in UnitIOTypeEnum]
    )

    unit_io_uuids: list[uuid_pkg.UUID] | None = Query([])


class UnitMqttTokenAuth(BaseModel):
    token: str
    topic: str


class StateStorage(BaseModel):
    state: str


class UnitEnvSizeRead(BaseModel):
    max_chars: int


class EnvJsonString(BaseModel):
    env_json_string: str


@dataclass
class UnitLogFilter(BasePaginationRestMixin[UnitLogQuery]):
    QUERY_TYPE = UnitLogQuery

    uuid: uuid_pkg.UUID

    level: list[str] | None = Query([item.value for item in LogLevel])

    order_by_create_date: OrderByDate | None = OrderByDate.desc
