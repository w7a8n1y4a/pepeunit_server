import uuid as uuid_pkg
from collections.abc import AsyncIterator, Sequence
from typing import Protocol

from app.entities.telemetry.data_pipe import DataPipeConfig, DataPipeIssue
from app.use_cases.shared.ports.documents import AsyncByteSource
from app.use_cases.telemetry.samples.aggregation import Aggregation
from app.use_cases.telemetry.samples.last_value import LastValue
from app.use_cases.telemetry.samples.n_records import NRecords
from app.use_cases.telemetry.samples.time_window import TimeWindow

type PipeSample = NRecords | TimeWindow | Aggregation


class DataPipeDocuments(Protocol):
    def decode(
        self, content: bytes
    ) -> DataPipeConfig | list[DataPipeIssue]: ...

    def load(self, content: str) -> DataPipeConfig: ...

    def dump(self, config: DataPipeConfig) -> str: ...

    def export_yaml(self, content: str) -> str: ...


class DataPipeCsv(Protocol):
    def read(
        self,
        config: DataPipeConfig,
        uuid: uuid_pkg.UUID,
        source: AsyncByteSource,
    ) -> AsyncIterator[PipeSample]: ...


class DataPipeCsvArchive(Protocol):
    def write(self, samples: Sequence[PipeSample | LastValue]) -> str: ...
