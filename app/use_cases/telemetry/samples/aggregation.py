import uuid as uuid_pkg
from dataclasses import dataclass
from datetime import datetime

from app.entities.telemetry.data_pipe_contract import AggregationFunctions


@dataclass(kw_only=True, slots=True)
class Aggregation:
    unit_io_uuid: uuid_pkg.UUID
    state: float
    aggregation_type: AggregationFunctions
    time_window_size: int
    create_datetime: datetime
    start_window_datetime: datetime
    end_window_datetime: datetime
