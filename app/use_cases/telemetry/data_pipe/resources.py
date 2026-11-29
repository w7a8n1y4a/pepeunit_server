import datetime as dt
import uuid as uuid_pkg

from app.use_cases.devices.io.management import ReadUnitIO
from app.use_cases.devices.io.results import UnitIOResourceWindow
from app.use_cases.shared.utc import UtcInstant
from app.use_cases.telemetry.ports.monitoring import DataPipeSamples


class ReadUnitIOResources:
    def __init__(
        self,
        *,
        data_pipe_repository: DataPipeSamples,
        read_unit_io: ReadUnitIO,
    ) -> None:
        self.data_pipe_repository = data_pipe_repository
        self.read_unit_io = read_unit_io

    def execute(self, uuid: uuid_pkg.UUID) -> list[UnitIOResourceWindow]:
        unit_io = self.read_unit_io.execute(uuid)
        now = dt.datetime.now(dt.UTC)
        rows = self.data_pipe_repository.list_resource_windows(
            unit_io.uuid, now
        )
        windows = []
        for window_start, window_end, requests, size, datapipe_size in rows:
            start = UtcInstant.aware(window_start)
            end = UtcInstant.aware(window_end)
            elapsed = (min(now, end) - start).total_seconds()
            windows.append(
                UnitIOResourceWindow(
                    start_window_datetime=start,
                    end_window_datetime=end,
                    requests_per_second=requests / elapsed
                    if elapsed > 0
                    else 0,
                    bytes_per_second=size / elapsed if elapsed > 0 else 0,
                    total_datapipe_bytes_increment=datapipe_size,
                )
            )
        return windows
