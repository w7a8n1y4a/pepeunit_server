import shutil
import tempfile
import zlib
from pathlib import Path

from app.entities.devices.firmware_contract import (
    FirmwareArchiveFormat,
    StaticRepoFileName,
)
from app.entities.repositories.repository import Repo
from app.entities.shared.json_value import JsonValue
from app.interface_adapters.outbound.git.worktree import GitRepoRepository
from app.use_cases.devices.environment.serialization import UnitEnvSerializer


class LocalFirmwareArchives:
    COPY_CHUNK_BYTES = 1024 * 1024

    def __init__(self, git: GitRepoRepository, directory: Path) -> None:
        self.git = git
        self.directory = directory

    def create(
        self,
        source: Repo | None,
        commit: str,
        environment: dict[str, JsonValue],
        archive_format: FirmwareArchiveFormat,
        wbits: int,
        level: int,
    ) -> str:
        firmware = Path(tempfile.mkdtemp(dir=self.directory))
        base_format = (
            FirmwareArchiveFormat.TAR
            if archive_format == FirmwareArchiveFormat.TGZ
            else archive_format
        )
        archive = firmware.with_suffix(f".{base_format.value}")
        try:
            if source is not None:
                self.git.checkout_firmware_sources(source, commit, firmware)
            self.write_environment(firmware, environment)
            shutil.make_archive(str(firmware), base_format.value, firmware)
            if archive_format == FirmwareArchiveFormat.TGZ:
                return str(self.compress(archive, wbits, level))
            return str(archive)
        except Exception:
            archive.unlink(missing_ok=True)
            raise
        finally:
            shutil.rmtree(firmware, ignore_errors=True)

    @staticmethod
    def write_environment(
        firmware: Path, environment: dict[str, JsonValue]
    ) -> None:
        for name in (StaticRepoFileName.ENV, StaticRepoFileName.IO_TOPICS):
            target = firmware / name
            if target.is_dir() and not target.is_symlink():
                shutil.rmtree(target)
            else:
                target.unlink(missing_ok=True)
        (firmware / StaticRepoFileName.ENV).write_text(
            UnitEnvSerializer.serialize(environment),
            encoding="utf-8",
            newline="\n",
        )

    @classmethod
    def compress(cls, archive: Path, wbits: int, level: int) -> Path:
        output = archive.with_suffix(".tgz")
        try:
            producer = zlib.compressobj(wbits=wbits, level=level)
            with archive.open("rb") as source, output.open("wb") as target:
                while chunk := source.read(cls.COPY_CHUNK_BYTES):
                    target.write(producer.compress(chunk))
                target.write(producer.flush())
        except Exception:
            output.unlink(missing_ok=True)
            raise
        finally:
            archive.unlink(missing_ok=True)
        return output
