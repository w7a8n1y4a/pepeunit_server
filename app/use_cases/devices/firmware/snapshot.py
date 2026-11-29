import uuid as uuid_pkg
from dataclasses import dataclass
from typing import TypedDict

from app.entities.devices.firmware import FirmwareSelection
from app.entities.devices.manifest.definition import FieldDeclarations
from app.entities.devices.protocol import ReservedInputBaseTopic


@dataclass(frozen=True, slots=True, kw_only=True)
class UnitVersionSelection:
    unit_uuid: uuid_pkg.UUID
    repo_uuid: uuid_pkg.UUID
    firmware: FirmwareSelection


class SnapshotCommitResult(TypedDict, total=False):
    commit: str
    error: str


class SnapshotManifestFields(TypedDict):
    input: FieldDeclarations
    output: FieldDeclarations
    reserved_inputs: list[ReservedInputBaseTopic]


class SnapshotManifestResult(TypedDict, total=False):
    manifest: SnapshotManifestFields
    error: str
