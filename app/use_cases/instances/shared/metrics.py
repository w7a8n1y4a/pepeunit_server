from dataclasses import dataclass


@dataclass(kw_only=True, slots=True)
class InstanceMetrics:
    user_count: int
    repo_count: int
    unit_count: int
    unit_io_count: int
    link_count: int
