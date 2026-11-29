import enum


class TelegramBotMode(str, enum.Enum):
    WEBHOOK = "webhook"
    POLLING = "pooling"


class InstanceResourceMetric(enum.StrEnum):
    CPU = "CPU"
    RAM = "RAM"
    NETWORK_WIDTH = "Network speed"
    POSTGRESQL = "PostgreSQL"
    CLICKHOUSE = "ClickHouse"
    MONTHLY_TRAFFIC = "Monthly traffic"


class LogFormat(str, enum.Enum):
    JSON = "json"
    PLAIN = "plain"


class BackendLogLevel(str, enum.Enum):
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"
