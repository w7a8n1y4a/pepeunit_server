import uuid as uuid_pkg
from dataclasses import replace

from app.entities.devices.firmware import InvalidFirmwareSelection
from app.entities.devices.manifest.definition import (
    ManifestDictionary,
    UnitDefinition,
)
from app.entities.devices.unit import Unit
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.repositories.repository import Repo
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.firmware.commits import FindFirmwareCommit
from app.use_cases.devices.firmware.errors import FirmwareSelectionError
from app.use_cases.devices.firmware.release_assets import ReleaseAssets
from app.use_cases.devices.manifest.reading import ReadCommittedManifest
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.devices.units.results import SelectedVersion
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.repositories.ports.worktrees import (
    RepositoryStore,
)
from app.use_cases.shared.validation.values import is_valid_object


class ResolveFirmware:
    def __init__(
        self,
        *,
        find_firmware_commit: FindFirmwareCommit,
        read_committed_manifest: ReadCommittedManifest,
    ) -> None:
        self.find_firmware_commit = find_firmware_commit
        self.read_committed_manifest = read_committed_manifest

    def execute(
        self, repo: Repo, unit: Unit
    ) -> tuple[str, str | None, UnitDefinition, ManifestDictionary]:
        selection = replace(unit.firmware, is_compilable_unit=False)
        try:
            selection.validate_pin()
            selected_commit, selected_tag = self.find_firmware_commit.execute(
                repo, selection
            )
            manifest, dictionary = self.read_committed_manifest.execute(
                repo, selected_commit
            )
            unit.select_manifest(is_compilable=manifest.is_compilable)
        except InvalidFirmwareSelection as error:
            raise FirmwareSelectionError(error) from error
        self.find_firmware_commit.require_release_tag(
            unit.firmware, selected_commit, selected_tag
        )
        if unit.is_compilable_unit:
            ReleaseAssets.find(
                repo, selected_tag, unit.target_firmware_platform
            )
        return (selected_commit, selected_tag, manifest, dictionary)


class ReadFirmwareVersion:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        find_firmware_commit: FindFirmwareCommit,
        repo_repository: RepositoryStore,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.find_firmware_commit = find_firmware_commit
        self.repo_repository = repo_repository
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID) -> SelectedVersion:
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
        selected_commit, selected_tag = self.find_firmware_commit.execute(
            repo, unit.firmware
        )
        return SelectedVersion(commit=selected_commit, tag=selected_tag)
