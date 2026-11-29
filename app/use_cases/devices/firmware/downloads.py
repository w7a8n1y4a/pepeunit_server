import itertools
import uuid as uuid_pkg

from app.entities.devices.firmware_contract import FirmwareArchiveFormat
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.environment.assembly import UnitEnvironment
from app.use_cases.devices.firmware.commits import FindFirmwareCommit
from app.use_cases.devices.manifest.reading import ReadCommittedManifest
from app.use_cases.devices.ports.artifacts import FirmwareArchives
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.devices.units.history import ExportUnitLogs
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.repositories.ports.worktrees import (
    RepositoryStore,
)
from app.use_cases.shared.errors import UnitError
from app.use_cases.shared.validation.values import is_valid_object


class DownloadFirmware:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        archives: FirmwareArchives,
        export_unit_logs: ExportUnitLogs,
        find_firmware_commit: FindFirmwareCommit,
        read_committed_manifest: ReadCommittedManifest,
        repo_repository: RepositoryStore,
        unit_environment: UnitEnvironment,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.archives = archives
        self.export_unit_logs = export_unit_logs
        self.find_firmware_commit = find_firmware_commit
        self.read_committed_manifest = read_committed_manifest
        self.repo_repository = repo_repository
        self.unit_environment = unit_environment
        self.unit_repository = unit_repository

    def execute(
        self,
        uuid: uuid_pkg.UUID,
        archive_format: FirmwareArchiveFormat,
        wbits: int = 15,
        level: int = 9,
    ) -> str:
        if archive_format == FirmwareArchiveFormat.TGZ:
            self.is_valid_wbits(wbits)
            self.export_unit_logs.is_valid_level(level)
        self.identity.authorization.check_access(
            [AgentType.USER, AgentType.UNIT]
        )
        unit = self.unit_repository.get(uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_ownership(
            unit, [OwnershipType.CREATOR, OwnershipType.UNIT]
        )
        repo = self.repo_repository.get(unit.repo_uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        selected_commit, _ = self.find_firmware_commit.execute(
            repo, unit.firmware
        )
        manifest, dictionary = self.read_committed_manifest.execute(
            repo, selected_commit
        )
        env_dict = self.unit_environment.generate_unified_env(
            unit, manifest, dictionary, selected_commit
        )
        self.unit_environment.validate_env(manifest, dictionary, env_dict)
        return self.archives.create(
            None if unit.is_compilable_unit else repo,
            selected_commit,
            env_dict,
            archive_format,
            wbits,
            level,
        )

    @staticmethod
    def is_valid_wbits(wbits: int):
        available_values_list = list(
            itertools.chain(range(-15, -8), range(9, 16), range(25, 32))
        )
        if wbits not in available_values_list:
            msg = f"Wbits {wbits} is not valid, available {available_values_list}"
            raise UnitError(msg, code=ErrorCode.UNIT_WBITS_INVALID)
