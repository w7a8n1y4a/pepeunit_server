import enum


class CacheKey(str, enum.Enum):
    INSTANCE_METRICS = "InstanceMetrics"
    INSTANCE_METRICS_PUBLIC = "InstanceMetricsPublic"
