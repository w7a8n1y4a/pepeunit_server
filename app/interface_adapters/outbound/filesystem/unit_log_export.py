from pathlib import Path
from tempfile import NamedTemporaryFile

from app.use_cases.telemetry.logs.records import UnitLog


class LocalUnitLogExport:
    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def write(self, logs: list[UnitLog]) -> str:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            suffix=".log",
            dir=self.directory,
            delete=False,
        ) as output:
            try:
                output.writelines(f"{log.to_log_line()}\n" for log in logs)
            except Exception:
                Path(output.name).unlink(missing_ok=True)
                raise
            return output.name
