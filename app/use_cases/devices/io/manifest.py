import uuid as uuid_pkg

from app.entities.devices.manifest.contract import FieldKey
from app.entities.devices.manifest.definition import (
    FieldDeclaration,
    UnitDefinition,
)
from app.entities.devices.unit_io import UnitIO
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.firmware.commits import FindFirmwareCommit
from app.use_cases.devices.manifest.reading import ReadCommittedManifest
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.repositories.ports.worktrees import (
    RepositoryStore,
)
from app.use_cases.shared.errors import UnitIOError
from app.use_cases.shared.validation.values import is_valid_object


class ReadSelectedManifest:
    def __init__(
        self,
        *,
        find_firmware_commit: FindFirmwareCommit,
        read_committed_manifest: ReadCommittedManifest,
        repo_repository: RepositoryStore,
        unit_repository: UnitStore,
    ) -> None:
        self.find_firmware_commit = find_firmware_commit
        self.read_committed_manifest = read_committed_manifest
        self.repo_repository = repo_repository
        self.unit_repository = unit_repository

    def execute(self, unit_uuid: uuid_pkg.UUID) -> tuple[str, UnitDefinition]:
        unit = self.unit_repository.get(unit_uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        repo = self.repo_repository.get(unit.repo_uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        selected_commit, _ = self.find_firmware_commit.execute(
            repo, unit.firmware
        )
        manifest, _ = self.read_committed_manifest.execute(
            repo, selected_commit
        )
        return (selected_commit, manifest)


class ManifestFields:
    @staticmethod
    def get_manifest_field(
        node: UnitIO,
        section: FieldKey,
        selected_commit: str,
        manifest: UnitDefinition,
    ) -> FieldDeclaration:
        field = getattr(manifest, section).get(node.topic_name)
        if field is None:
            msg = f"UnitIO {node.type} {node.topic_name!r} is missing for commit {selected_commit}"
            raise UnitIOError(msg, code=ErrorCode.UNIT_IO_NOT_FOUND)
        return field
