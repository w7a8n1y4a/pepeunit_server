import datetime as dt
from dataclasses import dataclass
from math import ceil, floor
from numbers import Real
from typing import ClassVar

from app.entities.devices.manifest.contract import FieldKey, FieldType
from app.entities.devices.manifest.definition import FieldDeclaration
from app.entities.shared.error_codes import ErrorCode
from app.entities.telemetry.data_pipe_contract import (
    ActivePeriodType,
    AggregationFunctions,
    DataPipeStage,
    DataPipeTransformationField,
    FilterTypeValueFiltering,
    FilterTypeValueThreshold,
    ProcessingPolicyType,
    TypeInputValue,
)


@dataclass(kw_only=True, slots=True)
class DataPipeModeOptions:
    policy_types: tuple[ProcessingPolicyType, ...]
    threshold_types: tuple[FilterTypeValueThreshold, ...] = ()
    aggregation_functions: tuple[AggregationFunctions, ...] = ()
    transformation_fields: tuple[DataPipeTransformationField, ...]


@dataclass(kw_only=True, slots=True)
class DataPipeNumericRange:
    min: int | float
    max: int | float


@dataclass(kw_only=True, slots=True)
class DataPipeOptions:
    value_type: FieldType
    modes: dict[TypeInputValue, DataPipeModeOptions]
    numeric_filter_range: DataPipeNumericRange | None = None
    time_window_sizes: list[int]


@dataclass(kw_only=True, slots=True)
class DataPipeIssue:
    stage: DataPipeStage
    message: str
    error_code: int


@dataclass(kw_only=True, slots=True)
class ActivePeriod:
    type: ActivePeriodType
    start: dt.datetime | None = None
    end: dt.datetime | None = None

    def check(self) -> DataPipeIssue | None:
        if self.type == ActivePeriodType.FROM_DATE and self.start is None:
            return DataPipeIssue(
                stage=DataPipeStage.ACTIVE_PERIOD,
                message="start must be provided for FROM_DATE",
                error_code=ErrorCode.DATAPIPE_ACTIVE_FROM_DATE_START,
            )
        if self.type == ActivePeriodType.TO_DATE and self.end is None:
            return DataPipeIssue(
                stage=DataPipeStage.ACTIVE_PERIOD,
                message="end must be provided for TO_DATE",
                error_code=ErrorCode.DATAPIPE_ACTIVE_TO_DATE_END,
            )
        if self.type != ActivePeriodType.DATE_RANGE:
            return None
        if self.start is None or self.end is None:
            return DataPipeIssue(
                stage=DataPipeStage.ACTIVE_PERIOD,
                message="start and end must be provided for DATE_RANGE",
                error_code=ErrorCode.DATAPIPE_ACTIVE_RANGE_BOUNDS,
            )
        start = self.start.replace(tzinfo=self.start.tzinfo or dt.UTC)
        end = self.end.replace(tzinfo=self.end.tzinfo or dt.UTC)
        if start >= end:
            return DataPipeIssue(
                stage=DataPipeStage.ACTIVE_PERIOD,
                message="start must be before end for DATE_RANGE",
                error_code=ErrorCode.DATAPIPE_ACTIVE_RANGE_ORDER,
            )
        return None


@dataclass(kw_only=True, slots=True)
class DataPipeFilterRule:
    type_value_filtering: FilterTypeValueFiltering | None = None
    filtering_values: list[str | int | float] | None = None
    type_value_threshold: FilterTypeValueThreshold | None = None
    threshold_min: int | None = None
    threshold_max: int | None = None

    def check_values(
        self, input_type: TypeInputValue, stage: DataPipeStage
    ) -> DataPipeIssue | None:
        if self.type_value_filtering and self.filtering_values:
            if input_type == TypeInputValue.NUMBER and not all(
                isinstance(value, Real) for value in self.filtering_values
            ):
                return DataPipeIssue(
                    stage=stage,
                    message="filtering_values must be numeric for NUMBER input",
                    error_code=ErrorCode.DATAPIPE_FILTER_VALUES_NUMBER,
                )
            if input_type == TypeInputValue.TEXT and not all(
                isinstance(value, str) for value in self.filtering_values
            ):
                return DataPipeIssue(
                    stage=stage,
                    message="filtering_values must be strings for TEXT input",
                    error_code=ErrorCode.DATAPIPE_FILTER_VALUES_TEXT,
                )
        if input_type != TypeInputValue.NUMBER:
            return None
        return self.check_threshold(stage)

    def check_threshold(self, stage: DataPipeStage) -> DataPipeIssue | None:
        if (
            self.type_value_threshold == FilterTypeValueThreshold.MIN
            and self.threshold_min is None
        ):
            return DataPipeIssue(
                stage=stage,
                message="threshold_min is required for MIN threshold",
                error_code=ErrorCode.DATAPIPE_THRESHOLD_MIN_REQUIRED,
            )
        if (
            self.type_value_threshold == FilterTypeValueThreshold.MAX
            and self.threshold_max is None
        ):
            return DataPipeIssue(
                stage=stage,
                message="threshold_max is required for MAX threshold",
                error_code=ErrorCode.DATAPIPE_THRESHOLD_MAX_REQUIRED,
            )
        if self.type_value_threshold != FilterTypeValueThreshold.RANGE:
            return None
        if self.threshold_min is None or self.threshold_max is None:
            return DataPipeIssue(
                stage=stage,
                message="Both threshold_min and threshold_max are required for RANGE threshold",
                error_code=ErrorCode.DATAPIPE_THRESHOLD_RANGE_REQUIRED,
            )
        if self.threshold_min >= self.threshold_max:
            return DataPipeIssue(
                stage=stage,
                message="threshold_min must be less than threshold_max",
                error_code=ErrorCode.DATAPIPE_THRESHOLD_RANGE_ORDER,
            )
        return None


@dataclass(kw_only=True, slots=True)
class FiltersConfig(DataPipeFilterRule):
    type_input_value: TypeInputValue
    max_rate: int
    last_unique_check: bool = False
    max_size: int

    def check(self, max_payload_bytes: int) -> DataPipeIssue | None:
        issue = self.check_values(self.type_input_value, DataPipeStage.FILTERS)
        if issue is not None:
            return issue
        if self.max_size > max_payload_bytes:
            return DataPipeIssue(
                stage=DataPipeStage.FILTERS,
                message=f"max_size must be <= {max_payload_bytes}",
                error_code=ErrorCode.DATAPIPE_MAX_SIZE,
            )
        return None

    def check_numeric_limits(
        self, numeric_range: DataPipeNumericRange
    ) -> list[DataPipeIssue]:
        lower = numeric_range.min
        upper = numeric_range.max
        values = []
        if self.type_value_filtering and self.filtering_values:
            values.extend(
                (f"filtering_values[{index}]", value)
                for index, value in enumerate(self.filtering_values)
            )
        if self.type_value_threshold in (
            FilterTypeValueThreshold.MIN,
            FilterTypeValueThreshold.RANGE,
        ):
            values.append(("threshold_min", self.threshold_min))
        if self.type_value_threshold in (
            FilterTypeValueThreshold.MAX,
            FilterTypeValueThreshold.RANGE,
        ):
            values.append(("threshold_max", self.threshold_max))

        issues = []
        for name, value in values:
            if isinstance(value, Real) and not lower <= value <= upper:
                issues.append(
                    DataPipeIssue(
                        stage=DataPipeStage.FILTERS,
                        message=f"{name} must be within the UnitIO range [{lower}, {upper}]",
                        error_code=ErrorCode.DATAPIPE_IO_RANGE_MISMATCH,
                    )
                )
        return issues


@dataclass(kw_only=True, slots=True)
class TransformationConfig:
    NUMBER_FIELDS: ClassVar[tuple[DataPipeTransformationField, ...]] = (
        DataPipeTransformationField.MULTIPLICATION_RATIO,
        DataPipeTransformationField.ROUND_DECIMAL_POINT,
    )
    TEXT_FIELDS: ClassVar[tuple[DataPipeTransformationField, ...]] = (
        DataPipeTransformationField.SLICE_START,
        DataPipeTransformationField.SLICE_END,
    )

    multiplication_ratio: float | None = None
    round_decimal_point: int | None = None
    slice_start: int | None = None
    slice_end: int | None = None


@dataclass(kw_only=True, slots=True)
class ProcessingPolicyConfig:
    MAX_RECORDS: ClassVar[int] = 1024

    policy_type: ProcessingPolicyType
    n_records_count: int | None = None
    time_window_size: int | None = None
    aggregation_functions: AggregationFunctions | None = None

    def check(self, time_window_sizes: list[int]) -> DataPipeIssue | None:
        stage = DataPipeStage.PROCESSING_POLICY
        if self.policy_type == ProcessingPolicyType.N_RECORDS:
            return self.check_record_count()
        if self.policy_type == ProcessingPolicyType.LAST_VALUE:
            return None
        if self.time_window_size is None:
            return DataPipeIssue(
                stage=stage,
                message="time_window_size is required",
                error_code=ErrorCode.DATAPIPE_TIME_WINDOW_REQUIRED,
            )
        if self.time_window_size not in time_window_sizes:
            return DataPipeIssue(
                stage=stage,
                message=f"Invalid time_window_size. Must be one of: {time_window_sizes}",
                error_code=ErrorCode.DATAPIPE_TIME_WINDOW_INVALID,
            )
        if (
            self.policy_type == ProcessingPolicyType.AGGREGATION
            and self.aggregation_functions is None
        ):
            return DataPipeIssue(
                stage=stage,
                message="aggregation_functions is required for AGGREGATION",
                error_code=ErrorCode.DATAPIPE_AGGREGATION_FUNCTIONS_REQUIRED,
            )
        return None

    def check_record_count(self) -> DataPipeIssue | None:
        if self.n_records_count is None:
            return DataPipeIssue(
                stage=DataPipeStage.PROCESSING_POLICY,
                message="n_records_count is required for N_RECORDS",
                error_code=ErrorCode.DATAPIPE_N_RECORDS_REQUIRED,
            )
        if not 0 < self.n_records_count <= self.MAX_RECORDS:
            return DataPipeIssue(
                stage=DataPipeStage.PROCESSING_POLICY,
                message=f"n_records_count must be between 1 and {self.MAX_RECORDS}",
                error_code=ErrorCode.DATAPIPE_N_RECORDS_RANGE,
            )
        return None


@dataclass(kw_only=True, slots=True)
class AlertsConfig(DataPipeFilterRule):
    is_enabled: bool = True
    consecutive_count: int = 1
    max_frequency: int = 10

    def check(self, input_type: TypeInputValue) -> DataPipeIssue | None:
        if self.type_value_filtering and not self.filtering_values:
            return DataPipeIssue(
                stage=DataPipeStage.ALERTS,
                message=f"filtering_values is required for {self.type_value_filtering.value} filtering",
                error_code=ErrorCode.DATAPIPE_FILTERING_VALUES_REQUIRED,
            )
        if (
            input_type == TypeInputValue.TEXT
            and self.type_value_threshold is not None
        ):
            return DataPipeIssue(
                stage=DataPipeStage.ALERTS,
                message="type_value_threshold is not applicable to TEXT input",
                error_code=ErrorCode.DATAPIPE_THRESHOLD_NOT_FOR_TEXT,
            )
        return self.check_values(input_type, DataPipeStage.ALERTS)


@dataclass(kw_only=True, slots=True)
class DataPipeConfig:
    active_period: ActivePeriod
    filters: FiltersConfig
    transformations: TransformationConfig | None = None
    processing_policy: ProcessingPolicyConfig
    alerts: AlertsConfig | None = None

    def check(
        self, max_payload_bytes: int, time_window_sizes: list[int]
    ) -> list[DataPipeIssue]:
        issues = (
            self.active_period.check(),
            self.filters.check(max_payload_bytes),
            self.processing_policy.check(time_window_sizes),
            self.alerts.check(self.filters.type_input_value)
            if self.alerts is not None
            else None,
        )
        return [issue for issue in issues if issue is not None]

    @staticmethod
    def options_for_unit_io(
        field: FieldDeclaration,
        time_window_sizes: list[int],
    ) -> DataPipeOptions:
        kind = FieldType(field[FieldKey.TYPE])
        modes = {
            TypeInputValue.TEXT: DataPipeModeOptions(
                policy_types=tuple(
                    item
                    for item in ProcessingPolicyType
                    if item != ProcessingPolicyType.AGGREGATION
                ),
                transformation_fields=TransformationConfig.TEXT_FIELDS,
            ),
        }
        numeric_range = None
        if kind in (FieldType.INT, FieldType.FLOAT):
            numeric_range = DataPipeNumericRange(
                min=field[FieldKey.MIN],
                max=field[FieldKey.MAX],
            )
            first_integer = ceil(numeric_range.min)
            last_integer = floor(numeric_range.max)
            threshold_types = ()
            if first_integer < last_integer:
                threshold_types = tuple(FilterTypeValueThreshold)
            elif first_integer == last_integer:
                threshold_types = (
                    FilterTypeValueThreshold.MIN,
                    FilterTypeValueThreshold.MAX,
                )
            modes[TypeInputValue.NUMBER] = DataPipeModeOptions(
                policy_types=tuple(ProcessingPolicyType),
                threshold_types=threshold_types,
                aggregation_functions=tuple(AggregationFunctions),
                transformation_fields=TransformationConfig.NUMBER_FIELDS,
            )
        return DataPipeOptions(
            value_type=kind,
            modes=modes,
            numeric_filter_range=numeric_range,
            time_window_sizes=time_window_sizes,
        )

    def check_unit_io(
        self, field: FieldDeclaration, time_window_sizes: list[int]
    ) -> list[DataPipeIssue]:
        options = self.options_for_unit_io(field, time_window_sizes)
        mode = options.modes.get(self.filters.type_input_value)
        threshold = self.filters.type_value_threshold
        issues = []
        if mode is None:
            issues.append(
                DataPipeIssue(
                    stage=DataPipeStage.FILTERS,
                    message=f"Number mode requires int or float UnitIO. This UnitIO is {options.value_type.value}.",
                    error_code=ErrorCode.DATAPIPE_IO_TYPE_MISMATCH,
                )
            )
        elif (
            self.filters.type_input_value == TypeInputValue.NUMBER
            and options.numeric_filter_range is not None
        ):
            issues.extend(
                self.filters.check_numeric_limits(options.numeric_filter_range)
            )
        elif threshold is not None and threshold not in mode.threshold_types:
            issues.append(
                DataPipeIssue(
                    stage=DataPipeStage.FILTERS,
                    message="type_value_threshold is not applicable to Text input",
                    error_code=ErrorCode.DATAPIPE_THRESHOLD_NOT_FOR_TEXT,
                )
            )

        policies = (mode or options.modes[TypeInputValue.TEXT]).policy_types
        if self.processing_policy.policy_type not in policies:
            issues.append(
                DataPipeIssue(
                    stage=DataPipeStage.PROCESSING_POLICY,
                    message="Aggregation requires Number mode and an int or float UnitIO",
                    error_code=ErrorCode.DATAPIPE_IO_TYPE_MISMATCH,
                )
            )

        transformations = self.transformations
        if transformations is None:
            return issues
        allowed_fields = mode.transformation_fields if mode else ()
        invalid_fields = {
            name
            for name in DataPipeTransformationField
            if name not in allowed_fields
            and getattr(transformations, name) is not None
        }
        if invalid_fields.intersection(TransformationConfig.NUMBER_FIELDS):
            issues.append(
                DataPipeIssue(
                    stage=DataPipeStage.TRANSFORMATIONS,
                    message="Multiplication and rounding require Number mode and an int or float UnitIO",
                    error_code=ErrorCode.DATAPIPE_IO_TYPE_MISMATCH,
                )
            )
        if invalid_fields.intersection(TransformationConfig.TEXT_FIELDS):
            issues.append(
                DataPipeIssue(
                    stage=DataPipeStage.TRANSFORMATIONS,
                    message="Slicing requires Text mode",
                    error_code=ErrorCode.DATAPIPE_IO_TYPE_MISMATCH,
                )
            )
        return issues
