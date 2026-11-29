from dataclasses import dataclass
from datetime import datetime
from typing import ClassVar


@dataclass(kw_only=True, slots=True)
class InstanceResourceSample:
    INTERVAL_SECONDS: ClassVar[int] = 60
    create_datetime: datetime
    cpu_percent: float
    ram_percent: float
    network_width_percent: float
    pu_instance_network_speed_limit: int
    pg_disk_percent: float
    cc_disk_percent: float


@dataclass(kw_only=True, slots=True)
class InstanceNetworkTraffic:
    period_start: datetime
    period_end: datetime
    sampled_minutes: int
    elapsed_minutes: int
    estimated_bytes: int
    limit_bytes: int
    limit_percent: float


@dataclass(frozen=True)
class LogporterUsage:
    cpu_percent: float
    ram_percent: float
    network_bytes_per_second: float
