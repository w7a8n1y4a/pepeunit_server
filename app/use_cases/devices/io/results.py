import datetime as dt
from dataclasses import dataclass, field
from typing import Literal

from app.entities.devices.protocol import MqttQos
from app.use_cases.telemetry.samples.aggregation import Aggregation
from app.use_cases.telemetry.samples.last_value import LastValue
from app.use_cases.telemetry.samples.n_records import NRecords
from app.use_cases.telemetry.samples.time_window import TimeWindow


@dataclass(kw_only=True, slots=True)
class UnitTopic:
    topic: str
    qos: MqttQos = MqttQos.AT_MOST_ONCE


@dataclass(kw_only=True, slots=True)
class UnitTopics:
    version: Literal[1] = 1
    input: dict[str, UnitTopic] = field(default_factory=dict)
    output: dict[str, UnitTopic] = field(default_factory=dict)


@dataclass(kw_only=True, slots=True)
class UnitIOResourceWindow:
    start_window_datetime: dt.datetime
    end_window_datetime: dt.datetime
    requests_per_second: float
    bytes_per_second: float
    total_datapipe_bytes_increment: int


@dataclass(kw_only=True, slots=True)
class PipeDataPage:
    count: int
    pipe_data: list[NRecords | TimeWindow | Aggregation | LastValue]
