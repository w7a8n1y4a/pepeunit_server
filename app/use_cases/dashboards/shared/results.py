import datetime as dt
import json
import uuid as uuid_pkg
from dataclasses import dataclass

from app.entities.dashboards.enums import DashboardPanelTypeEnum
from app.entities.devices.unit_io import UnitIO
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.json_value import JsonValue
from app.entities.telemetry.data_pipe_contract import TypeInputValue
from app.use_cases.shared.errors import GrafanaError
from app.use_cases.telemetry.samples.aggregation import Aggregation
from app.use_cases.telemetry.samples.last_value import LastValue
from app.use_cases.telemetry.samples.n_records import NRecords
from app.use_cases.telemetry.samples.time_window import TimeWindow


@dataclass(kw_only=True, slots=True)
class DatasourceSample:
    time: dt.datetime
    value: JsonValue

    @classmethod
    def from_record(
        cls,
        record: NRecords | TimeWindow | Aggregation | LastValue,
        input_type: TypeInputValue,
        *,
        is_forced_to_json: bool,
    ) -> DatasourceSample:
        if isinstance(record, Aggregation):
            time = record.end_window_datetime
        elif isinstance(record, LastValue):
            time = record.last_update_datetime
        else:
            time = record.create_datetime
        return cls(
            time=time,
            value=cls.read_value(
                record.state, input_type, is_forced_to_json=is_forced_to_json
            ),
        )

    @staticmethod
    def read_value(
        state: str | float,
        input_type: TypeInputValue,
        *,
        is_forced_to_json: bool,
    ) -> JsonValue:
        try:
            if is_forced_to_json and isinstance(state, str):
                return json.loads(state)
            if input_type == TypeInputValue.NUMBER:
                return float(state)
            if input_type == TypeInputValue.TEXT:
                return state
        except ValueError as error:
            msg = "Invalid DataPipe sample value"
            raise GrafanaError(
                msg, code=ErrorCode.GRAFANA_VALUE_NOT_SUPPORTED
            ) from error
        msg = "Processing this value not supported"
        raise GrafanaError(msg, code=ErrorCode.GRAFANA_VALUE_NOT_SUPPORTED)


@dataclass(kw_only=True, slots=True)
class PanelUnitIO:
    unit_io: UnitIO
    is_last_data: bool
    is_forced_to_json: bool
    unit_with_unit_io_name: str


@dataclass(kw_only=True, slots=True)
class DashboardPanelView:
    uuid: uuid_pkg.UUID
    type: DashboardPanelTypeEnum
    title: str
    create_datetime: dt.datetime
    creator_uuid: uuid_pkg.UUID
    dashboard_uuid: uuid_pkg.UUID
    unit_ios_for_panel: list[PanelUnitIO]


@dataclass(kw_only=True, slots=True)
class DashboardPanels:
    count: int
    panels: list[DashboardPanelView]


@dataclass(frozen=True, slots=True, kw_only=True)
class DashboardTarget:
    token: str
    example_value: JsonValue
    lookback: dt.timedelta | None


@dataclass(frozen=True, slots=True, kw_only=True)
class DashboardPublicationPanel:
    type: DashboardPanelTypeEnum
    title: str
    targets: list[DashboardTarget]


@dataclass(frozen=True, slots=True, kw_only=True)
class PublishedDashboard:
    url: str
    version: int
