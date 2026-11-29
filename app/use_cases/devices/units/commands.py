import uuid as uuid_pkg
from dataclasses import dataclass

from app.entities.shared.enums import VisibilityLevel


@dataclass(frozen=True, slots=True, kw_only=True)
class NewUnit:
    repo_uuid: uuid_pkg.UUID
    visibility_level: VisibilityLevel
    name: str
    target_branch: str
    is_auto_update_unit: bool = True
    is_only_tag_update: bool = True
    target_firmware_platform: str | None = None
    target_commit: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class ChangeUnitIO:
    visibility_level: VisibilityLevel | None = None
    is_rewritable_input: bool | None = None
    is_data_pipe_active: bool | None = None
    max_connections: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class LinkEndpoints:
    output_uuid: uuid_pkg.UUID
    input_uuid: uuid_pkg.UUID
