import uuid as uuid_pkg
from datetime import datetime

from pydantic import BaseModel

from app.entities.telemetry.data_pipe_contract import (
    AggregationFunctions,
    TypeInputValue,
)


class LastValue(BaseModel):
    unit_io_uuid: uuid_pkg.UUID
    state: str
    last_update_datetime: datetime


class Aggregation(BaseModel):
    unit_io_uuid: uuid_pkg.UUID
    state: float
    aggregation_type: AggregationFunctions
    time_window_size: int
    create_datetime: datetime
    start_window_datetime: datetime
    end_window_datetime: datetime


class NRecords(BaseModel):
    unit_io_uuid: uuid_pkg.UUID
    state: str
    state_type: TypeInputValue
    create_datetime: datetime
    max_count: int
    size: int


class TimeWindow(BaseModel):
    unit_io_uuid: uuid_pkg.UUID
    state: str
    state_type: TypeInputValue
    create_datetime: datetime
    expiration_datetime: datetime
    size: int
