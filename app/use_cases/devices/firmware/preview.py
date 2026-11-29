import uuid as uuid_pkg
from dataclasses import replace

from app.entities.devices.firmware import InvalidFirmwareSelection
from app.entities.devices.unit import UnitRevision
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.environment.assembly import UnitEnvironment
from app.use_cases.devices.firmware.commits import FindFirmwareCommit
from app.use_cases.devices.firmware.errors import FirmwareSelectionError
from app.use_cases.devices.firmware.selection import ResolveFirmware
from app.use_cases.devices.manifest.diff import UnitManifestDiff
from app.use_cases.devices.manifest.reading import ReadCommittedManifest
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.devices.units.results import FirmwareUpdatePreview
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.repositories.ports.worktrees import (
    RepositoryStore,
)
from app.use_cases.shared.errors import UnitError
from app.use_cases.shared.validation.values import is_valid_object


class PreviewFirmwareChange:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        find_firmware_commit: FindFirmwareCommit,
        read_committed_manifest: ReadCommittedManifest,
        repo_repository: RepositoryStore,
        resolve_firmware: ResolveFirmware,
        unit_environment: UnitEnvironment,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.find_firmware_commit = find_firmware_commit
        self.read_committed_manifest = read_committed_manifest
        self.repo_repository = repo_repository
        self.resolve_firmware = resolve_firmware
        self.unit_environment = unit_environment
        self.unit_repository = unit_repository

    def execute(
        self, uuid: uuid_pkg.UUID, data: UnitRevision
    ) -> FirmwareUpdatePreview:
        self.identity.authorization.check_access([AgentType.USER])
        unit = self.unit_repository.get(uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_ownership(
            unit, [OwnershipType.CREATOR]
        )
        candidate = replace(unit)
        try:
            candidate.revise(data)
        except InvalidFirmwareSelection as error:
            raise FirmwareSelectionError(error) from error
        if candidate.is_auto_update_unit:
            msg = "Update preview is available for manual updates only"
            raise UnitError(
                msg, code=ErrorCode.UNIT_UPDATE_PREVIEW_MANUAL_ONLY
            )
        repo = self.repo_repository.get(unit.repo_uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        selected_commit, _ = self.find_firmware_commit.execute(
            repo, unit.firmware
        )
        target_commit, _, after, after_dictionary = (
            self.resolve_firmware.execute(repo, candidate)
        )
        warnings = []
        if selected_commit != target_commit:
            before, before_dictionary = self.read_committed_manifest.execute(
                repo, selected_commit
            )
            warnings = list(
                UnitManifestDiff.compare(
                    before,
                    after,
                    self.unit_environment.env_fields(
                        before, before_dictionary
                    ),
                    self.unit_environment.env_fields(after, after_dictionary),
                )
            )
        return FirmwareUpdatePreview(
            selected_commit=selected_commit,
            target_commit=target_commit,
            warnings=warnings,
        )
