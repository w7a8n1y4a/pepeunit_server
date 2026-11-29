import uuid as uuid_pkg

from pydantic import Base64Bytes, BaseModel

from app.entities.devices.firmware import FirmwareSelection
from app.use_cases.devices.firmware.snapshot import UnitVersionSelection


class UnitVersionSelectionDocument(BaseModel):
    unit_uuid: uuid_pkg.UUID
    repo_uuid: uuid_pkg.UUID
    target_branch: str
    target_commit: str | None
    is_auto_update_unit: bool
    is_compilable_unit: bool
    is_only_tag_update: bool

    def to_selection(self) -> UnitVersionSelection:
        return UnitVersionSelection(
            unit_uuid=self.unit_uuid,
            repo_uuid=self.repo_uuid,
            firmware=FirmwareSelection(
                target_branch=self.target_branch,
                target_commit=self.target_commit,
                is_auto_update_unit=self.is_auto_update_unit,
                is_compilable_unit=self.is_compilable_unit,
                is_only_tag_update=self.is_only_tag_update,
            ),
        )


class SnapshotManifestSource(BaseModel):
    repo_uuid: uuid_pkg.UUID
    commit: str
    content: Base64Bytes
