import csv
import uuid as uuid_pkg
import zipfile
from collections.abc import AsyncIterator, Sequence
from dataclasses import asdict
from datetime import datetime
from io import TextIOWrapper
from pathlib import Path
from tempfile import NamedTemporaryFile

from app.entities.telemetry.data_pipe import DataPipeConfig
from app.interface_adapters.outbound.documents.csv.validation.samples import (
    StreamingCSVValidator,
)
from app.interface_adapters.shared.datetime_format import UtcDatetime
from app.use_cases.shared.ports.documents import AsyncByteSource
from app.use_cases.telemetry.ports.data_pipe import PipeSample
from app.use_cases.telemetry.samples.last_value import LastValue


class CsvDataPipeReader:
    def __init__(self, minimum_time_window: int) -> None:
        self.minimum_time_window = minimum_time_window

    async def read(
        self,
        config: DataPipeConfig,
        uuid: uuid_pkg.UUID,
        source: AsyncByteSource,
    ) -> AsyncIterator[PipeSample]:
        validator = StreamingCSVValidator(config, self.minimum_time_window)
        async for record in validator.iter_validated_streaming(uuid, source):
            yield record


class CsvDataPipeArchive:
    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def write(self, samples: Sequence[PipeSample | LastValue]) -> str:
        with NamedTemporaryFile(
            prefix="dp_data_", suffix=".zip", dir=self.directory, delete=False
        ) as output:
            path = Path(output.name)
            try:
                with (
                    zipfile.ZipFile(
                        output, "w", compression=zipfile.ZIP_DEFLATED
                    ) as archive,
                    archive.open(path.with_suffix(".csv").name, "w") as entry,
                    TextIOWrapper(entry, encoding="utf-8", newline="") as file,
                ):
                    writer = csv.writer(file)
                    writer.writerow(asdict(samples[0]).keys())
                    for sample in samples:
                        writer.writerow(
                            UtcDatetime.format_datetime(value)
                            if isinstance(value, datetime)
                            else value
                            for value in asdict(sample).values()
                        )
            except Exception:
                path.unlink(missing_ok=True)
                raise
        return str(path)
