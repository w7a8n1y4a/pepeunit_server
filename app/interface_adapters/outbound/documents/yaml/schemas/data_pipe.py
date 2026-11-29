import datetime as dt
from typing import ClassVar

from pydantic import BaseModel, Field

from app.entities.telemetry.data_pipe_contract import (
    ActivePeriodType,
    AggregationFunctions,
    FilterTypeValueFiltering,
    FilterTypeValueThreshold,
    ProcessingPolicyType,
    TypeInputValue,
)


class ActivePeriod(BaseModel):
    type: ActivePeriodType
    start: dt.datetime | None = None
    end: dt.datetime | None = None


class FilterRule(BaseModel):
    type_value_filtering: FilterTypeValueFiltering | None = None
    filtering_values: list[str | int | float] | None = None
    type_value_threshold: FilterTypeValueThreshold | None = None
    threshold_min: int | None = None
    threshold_max: int | None = None


class FiltersConfig(FilterRule):
    MAX_RATE: ClassVar[int] = 86_400

    type_input_value: TypeInputValue
    max_rate: int = Field(ge=0, le=MAX_RATE)
    last_unique_check: bool = False
    max_size: int = Field(ge=0)


class TransformationConfig(BaseModel):
    MAX_DECIMAL_PLACES: ClassVar[int] = 7

    multiplication_ratio: float | None = None
    round_decimal_point: int | None = Field(
        default=None, ge=0, le=MAX_DECIMAL_PLACES
    )
    slice_start: int | None = None
    slice_end: int | None = None


class ProcessingPolicyConfig(BaseModel):
    policy_type: ProcessingPolicyType
    n_records_count: int | None = None
    time_window_size: int | None = None
    aggregation_functions: AggregationFunctions | None = None


class AlertsConfig(FilterRule):
    MAX_CONSECUTIVE_COUNT: ClassVar[int] = 1_024
    MIN_FREQUENCY: ClassVar[int] = 10
    MAX_FREQUENCY: ClassVar[int] = 86_400

    is_enabled: bool = True
    consecutive_count: int = Field(default=1, ge=1, le=MAX_CONSECUTIVE_COUNT)
    max_frequency: int = Field(
        default=MIN_FREQUENCY, ge=MIN_FREQUENCY, le=MAX_FREQUENCY
    )


class DataPipeConfig(BaseModel):
    active_period: ActivePeriod
    filters: FiltersConfig
    transformations: TransformationConfig | None = None
    processing_policy: ProcessingPolicyConfig
    alerts: AlertsConfig | None = None
