import uuid as uuid_pkg

from app.entities.devices.manifest.definition import (
    ManifestDictionary,
    UnitDefinition,
)
from app.entities.devices.unit import Unit
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.firmware.commits import FindFirmwareCommit
from app.use_cases.devices.manifest.reading import ReadCommittedManifest
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.repositories.ports.worktrees import (
    RepositoryStore,
)
from app.use_cases.shared.validation.values import is_valid_object


class ReadOwnedUnitManifest:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        find_firmware_commit: FindFirmwareCommit,
        read_committed_manifest: ReadCommittedManifest,
        repo_repository: RepositoryStore,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.find_firmware_commit = find_firmware_commit
        self.read_committed_manifest = read_committed_manifest
        self.repo_repository = repo_repository
        self.unit_repository = unit_repository

    def execute(
        self, uuid: uuid_pkg.UUID
    ) -> tuple[Unit, str, UnitDefinition, ManifestDictionary]:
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
        return (unit, selected_commit, manifest, dictionary)
