from dataclasses import dataclass

from app.entities.devices.enums import UnitSchemaWarningKind
from app.entities.devices.manifest.contract import FieldType


@dataclass(kw_only=True, slots=True)
class SelectedVersion:
    commit: str
    tag: str | None = None


@dataclass(kw_only=True, slots=True)
class UnitSchemaWarning:
    kind: UnitSchemaWarningKind
    path: tuple[str, ...]
    before_type: FieldType | None = None
    after_type: FieldType | None = None


@dataclass(kw_only=True, slots=True)
class FirmwareUpdatePreview:
    selected_commit: str
    target_commit: str
    warnings: list[UnitSchemaWarning]


@dataclass(kw_only=True, slots=True)
class UnitEnvironmentSize:
    max_chars: int
