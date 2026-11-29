import enum


class LogLevel(str, enum.Enum):
    """
    Types of log levels
    """

    DEBUG = "Debug"
    INFO = "Info"
    WARNING = "Warning"
    ERROR = "Error"
    CRITICAL = "Critical"


class RelativeTimeUnit(enum.StrEnum):
    SECONDS = "s"
    MINUTES = "m"
    HOURS = "h"
    DAYS = "d"
    MONTHS = "M"
    YEARS = "y"
