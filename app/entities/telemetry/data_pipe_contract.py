import enum


class DataPipeStatus(str, enum.Enum):
    """
    Types of state data pipeline
    """

    ACTIVE = "Active"
    INACTIVE = "Inactive"
    ERROR = "Error"


class DataPipeStage(str, enum.Enum):
    """
    Stages data pipeline
    """

    ACTIVE_PERIOD = "ActivePeriod"
    FILTERS = "Filters"
    TRANSFORMATIONS = "Transformations"
    PROCESSING_POLICY = "ProcessingPolicy"
    ALERTS = "Alerts"


class ActivePeriodType(str, enum.Enum):
    PERMANENT = "Permanent"
    FROM_DATE = "FromDate"
    TO_DATE = "ToDate"
    DATE_RANGE = "DateRange"


class TypeInputValue(str, enum.Enum):
    TEXT = "Text"
    NUMBER = "Number"


class FilterTypeValueFiltering(str, enum.Enum):
    WHITELIST = "WhiteList"
    BLACKLIST = "BlackList"


class FilterTypeValueThreshold(str, enum.Enum):
    MIN = "Min"
    MAX = "Max"
    RANGE = "Range"


class DataPipeTransformationField(str, enum.Enum):
    MULTIPLICATION_RATIO = "multiplication_ratio"
    ROUND_DECIMAL_POINT = "round_decimal_point"
    SLICE_START = "slice_start"
    SLICE_END = "slice_end"


class ProcessingPolicyType(str, enum.Enum):
    LAST_VALUE = "LastValue"
    N_RECORDS = "NRecords"
    TIME_WINDOW = "TimeWindow"
    AGGREGATION = "Aggregation"


class AggregationFunctions(str, enum.Enum):
    AVG = "Avg"
    MIN = "Min"
    MAX = "Max"
    SUM = "Sum"
