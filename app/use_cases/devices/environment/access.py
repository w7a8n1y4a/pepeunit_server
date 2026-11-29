import datetime as dt
import uuid as uuid_pkg

from app.entities.devices.manifest.contract import FieldKey
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import JsonPayload, NotFoundEntity
from app.entities.shared.json_value import JsonValue
from app.use_cases.devices.environment.assembly import UnitEnvironment
from app.use_cases.devices.environment.manifest import ReadOwnedUnitManifest
from app.use_cases.devices.environment.serialization import UnitEnvSerializer
from app.use_cases.devices.environment.size import UnitEnvSize
from app.use_cases.devices.firmware.commits import FindFirmwareCommit
from app.use_cases.devices.manifest.reading import ReadCommittedManifest
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.devices.units.results import UnitEnvironmentSize
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.repositories.ports.worktrees import (
    RepositoryStore,
)
from app.use_cases.shared.errors import GitRepoError
from app.use_cases.shared.validation.values import (
    is_valid_json,
    is_valid_object,
)


class ReadUnitEnvironment:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        read_owned_unit_manifest: ReadOwnedUnitManifest,
        unit_environment: UnitEnvironment,
    ) -> None:
        self.identity = identity
        self.read_owned_unit_manifest = read_owned_unit_manifest
        self.unit_environment = unit_environment

    def execute(self, uuid: uuid_pkg.UUID) -> dict[str, JsonValue]:
        unit, selected_commit, manifest, dictionary = (
            self.read_owned_unit_manifest.execute(uuid)
        )
        env = self.unit_environment.generate_unified_env(
            unit, manifest, dictionary, selected_commit
        )
        if self.identity.current_agent.type == AgentType.UNIT:
            self.unit_environment.validate_env(manifest, dictionary, env)
        return env


class MeasureUnitEnvironment:
    def __init__(
        self,
        *,
        read_owned_unit_manifest: ReadOwnedUnitManifest,
        unit_environment: UnitEnvironment,
    ) -> None:
        self.read_owned_unit_manifest = read_owned_unit_manifest
        self.unit_environment = unit_environment

    def execute(self, uuid: uuid_pkg.UUID) -> UnitEnvironmentSize:
        unit, selected_commit, manifest, dictionary = (
            self.read_owned_unit_manifest.execute(uuid)
        )
        fields = self.unit_environment.env_fields(manifest, dictionary)
        runtime_values = self.unit_environment.runtime_env(
            unit.uuid, selected_commit
        )
        fixed = {
            name: runtime_values[name]
            for name in fields
            if name in runtime_values
        }
        self.unit_environment.validate_env_values(manifest, fields, fixed)
        max_chars = len(UnitEnvSerializer.serialize(fixed))
        editable = {
            name: field for name, field in fields.items() if name not in fixed
        }
        for name, size in UnitEnvSize.calculate(editable).items():
            if size is None:
                if editable[name][FieldKey.OPTIONAL]:
                    continue
                msg = f"Required environment variable env.{name} has no valid value"
                raise GitRepoError(
                    msg, code=ErrorCode.GIT_REPO_UNIT_MANIFEST_INVALID
                )
            max_chars += len(UnitEnvSerializer.format_line(name, "")) + size
        return UnitEnvironmentSize(max_chars=max_chars)


class SaveUnitEnvironment:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        find_firmware_commit: FindFirmwareCommit,
        read_committed_manifest: ReadCommittedManifest,
        repo_repository: RepositoryStore,
        unit_environment: UnitEnvironment,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.find_firmware_commit = find_firmware_commit
        self.read_committed_manifest = read_committed_manifest
        self.repo_repository = repo_repository
        self.unit_environment = unit_environment
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID, env_json_str: str) -> None:
        self.identity.authorization.check_access([AgentType.USER])
        unit = self.unit_repository.get(uuid, for_update=True)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_ownership(
            unit, [OwnershipType.CREATOR]
        )
        repo = self.repo_repository.get(unit.repo_uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        selected_commit, _ = self.find_firmware_commit.execute(
            repo, unit.firmware
        )
        manifest, dictionary = self.read_committed_manifest.execute(
            repo, selected_commit
        )
        submitted = self.unit_environment.require_env_object(
            is_valid_json(env_json_str, JsonPayload.UNIT_ENV)
        )
        env = self.unit_environment.generate_unified_env(
            unit, manifest, dictionary, selected_commit, submitted
        )
        self.unit_environment.save_validated_env(
            unit, manifest, dictionary, env
        )
        unit.last_update_datetime = dt.datetime.now(dt.UTC)
        self.unit_repository.update(unit.uuid, unit)


class ResetUnitEnvironment:
    def __init__(
        self, *, identity: RequestIdentity, unit_repository: UnitStore
    ) -> None:
        self.identity = identity
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID) -> None:
        self.identity.authorization.check_access([AgentType.USER])
        unit = self.unit_repository.get(uuid, for_update=True)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_ownership(
            unit, [OwnershipType.CREATOR]
        )
        unit.cipher_env_dict = None
        unit.last_update_datetime = dt.datetime.now(dt.UTC)
        self.unit_repository.update(unit.uuid, unit)
