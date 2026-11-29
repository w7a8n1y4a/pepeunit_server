import datetime as dt
import uuid as uuid_pkg
from dataclasses import dataclass
from operator import not_
from typing import Literal

from fastapi import Query
from pydantic import BaseModel, Field

from app.entities.devices.enums import UnitIOCompatibilityIssue, UnitIOTypeEnum
from app.entities.devices.manifest.contract import FieldType
from app.entities.devices.protocol import MqttQos
from app.entities.shared.enums import OrderByDate, VisibilityLevel
from app.entities.telemetry.data_pipe_contract import (
    AggregationFunctions,
    DataPipeStage,
    DataPipeTransformationField,
    FilterTypeValueThreshold,
    ProcessingPolicyType,
    TypeInputValue,
)
from app.interface_adapters.inbound.http.schemas.common.pagination import (
    BasePaginationRestMixin,
)
from app.interface_adapters.inbound.http.schemas.telemetry.data_pipe import (
    Aggregation,
    LastValue,
    NRecords,
    TimeWindow,
)
from app.use_cases.shared.queries.filters import DataPipeQuery, UnitIOQuery


class UnitIOTopicRead(BaseModel):
    topic: str
    qos: MqttQos = Field(MqttQos.AT_MOST_ONCE, exclude_if=not_)


class UnitIOTopicsRead(BaseModel):
    version: Literal[1] = 1
    input: dict[str, UnitIOTopicRead] = Field(default_factory=dict)
    output: dict[str, UnitIOTopicRead] = Field(default_factory=dict)


class UnitIOUpdate(BaseModel):
    visibility_level: VisibilityLevel | None = None
    is_rewritable_input: bool | None = None
    is_data_pipe_active: bool | None = None
    max_connections: int | None = None


class UnitIOResourceWindowRead(BaseModel):
    start_window_datetime: dt.datetime
    end_window_datetime: dt.datetime
    requests_per_second: float
    bytes_per_second: float
    total_datapipe_bytes_increment: int


class UnitIOSetState(BaseModel):
    state: str


@dataclass
class UnitIOFilter(BasePaginationRestMixin[UnitIOQuery]):
    QUERY_TYPE = UnitIOQuery

    uuids: list[uuid_pkg.UUID] | None = Query([])

    unit_uuid: uuid_pkg.UUID | None = None
    search_string: str | None = None

    type: list[str] | None = Query([item.value for item in UnitIOTypeEnum])
    visibility_level: list[str] | None = Query(
        [item.value for item in VisibilityLevel]
    )

    order_by_create_date: OrderByDate | None = OrderByDate.desc

    output_uuid: uuid_pkg.UUID | None = None


class LinkRead(BaseModel):
    uuid: uuid_pkg.UUID
    output_uuid: uuid_pkg.UUID
    input_uuid: uuid_pkg.UUID


class LinkCompatibilityRead(BaseModel):
    compatible: bool
    depends_on_value: bool
    issue: UnitIOCompatibilityIssue | None
    path: tuple[str, ...]


class LinkCreate(BaseModel):
    output_uuid: uuid_pkg.UUID
    input_uuid: uuid_pkg.UUID


class DataPipeModeOptions(BaseModel):
    policy_types: tuple[ProcessingPolicyType, ...]
    threshold_types: tuple[FilterTypeValueThreshold, ...] = ()
    aggregation_functions: tuple[AggregationFunctions, ...] = ()
    transformation_fields: tuple[DataPipeTransformationField, ...]


class DataPipeNumericRange(BaseModel):
    min: int | float
    max: int | float


class DataPipeConfigOptionsRead(BaseModel):
    value_type: FieldType
    modes: dict[TypeInputValue, DataPipeModeOptions]
    numeric_filter_range: DataPipeNumericRange | None = None
    time_window_sizes: list[int]


class DataPipeValidationErrorRead(BaseModel):
    stage: DataPipeStage
    message: str
    error_code: int


@dataclass
class DataPipeFilter(BasePaginationRestMixin[DataPipeQuery]):
    QUERY_TYPE = DataPipeQuery

    uuid: uuid_pkg.UUID
    type: ProcessingPolicyType

    search_string: str | None = None

    aggregation_type: list[str] | None = Query(
        [item.value for item in AggregationFunctions]
    )
    time_window_size: int | None = None

    start_agg_window_datetime: dt.datetime | None = None
    end_agg_window_datetime: dt.datetime | None = None

    start_create_datetime: dt.datetime | None = None
    end_create_datetime: dt.datetime | None = None

    relative_time: str | None = None

    order_by_create_date: OrderByDate | None = OrderByDate.desc


class PipeDataResult(BaseModel):
    count: int
    pipe_data: list[NRecords | TimeWindow | Aggregation | LastValue]
