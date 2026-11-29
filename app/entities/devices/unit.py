import json
import uuid as uuid_pkg
from dataclasses import dataclass, field, replace
from datetime import datetime

from app.entities.devices.enums import UnitFirmwareUpdateStatus
from app.entities.devices.firmware import FirmwareSelection
from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.json_value import JsonValue


@dataclass(frozen=True, slots=True, kw_only=True)
class UnitRevision:
    visibility_level: VisibilityLevel | None = None
    name: str | None = None
    target_branch: str | None = None
    is_auto_update_unit: bool | None = None
    is_only_tag_update: bool | None = None
    target_firmware_platform: str | None = None
    target_commit: str | None = None


@dataclass(kw_only=True, eq=False)
class Unit:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    icon_uuid: uuid_pkg.UUID | None = None
    visibility_level: VisibilityLevel = VisibilityLevel.PUBLIC
    name: str
    create_datetime: datetime
    is_auto_update_unit: bool = True
    is_compilable_unit: bool = False
    is_only_tag_update: bool = True
    target_firmware_platform: str | None = None
    target_branch: str
    target_commit: str | None = None
    last_update_datetime: datetime
    unit_state_dict: str | None = None
    current_commit_version: str | None = None
    cipher_env_dict: str | None = None
    cipher_state_storage: str | None = None
    firmware_update_status: UnitFirmwareUpdateStatus | None = None
    firmware_update_error: str | None = None
    last_firmware_update_datetime: datetime | None = None
    creator_uuid: uuid_pkg.UUID | None = None
    repo_uuid: uuid_pkg.UUID

    @property
    def unit_state(self) -> dict[str, JsonValue] | None:
        if not self.unit_state_dict:
            return None
        try:
            state = json.loads(self.unit_state_dict)
        except ValueError:
            return None
        return state if isinstance(state, dict) else None

    @property
    def firmware(self) -> FirmwareSelection:
        return FirmwareSelection(
            target_branch=self.target_branch,
            target_commit=self.target_commit,
            is_auto_update_unit=self.is_auto_update_unit,
            is_only_tag_update=self.is_only_tag_update,
            is_compilable_unit=self.is_compilable_unit,
        )

    def revise(self, revision: UnitRevision) -> None:
        selection = self.firmware
        if revision.target_branch is not None:
            selection = replace(
                selection, target_branch=revision.target_branch
            )
        if revision.is_auto_update_unit is not None:
            selection = replace(
                selection, is_auto_update_unit=revision.is_auto_update_unit
            )
        commit = self.target_commit
        if self.is_auto_update_unit and not selection.is_auto_update_unit:
            commit = None
        if revision.target_commit is not None:
            commit = revision.target_commit
        selection = replace(selection, target_commit=commit)
        selection.validate_pin()

        if revision.name is not None:
            self.name = revision.name
        if revision.visibility_level is not None:
            self.visibility_level = revision.visibility_level
        self.target_branch = selection.target_branch
        self.target_commit = selection.target_commit
        self.is_auto_update_unit = selection.is_auto_update_unit
        if revision.target_firmware_platform is not None:
            self.target_firmware_platform = revision.target_firmware_platform
        if revision.is_only_tag_update is not None:
            self.is_only_tag_update = revision.is_only_tag_update

    def select_manifest(self, *, is_compilable: bool) -> None:
        selection = FirmwareSelection(
            target_branch=self.target_branch,
            target_commit=self.target_commit,
            is_auto_update_unit=self.is_auto_update_unit,
            is_only_tag_update=self.is_only_tag_update,
            is_compilable_unit=is_compilable,
        )
        selection.validate()
        if selection.is_auto_update_unit:
            self.target_commit = None
        self.is_compilable_unit = is_compilable

    def record_firmware_request(self, requested_at: datetime) -> None:
        self.firmware_update_error = None
        self.last_firmware_update_datetime = requested_at
        self.firmware_update_status = UnitFirmwareUpdateStatus.REQUEST_SENT

    def record_firmware_error(self, message: str) -> None:
        self.firmware_update_error = message
        self.last_firmware_update_datetime = None
        self.firmware_update_status = UnitFirmwareUpdateStatus.ERROR

    def mark_updated(self, at: datetime) -> None:
        self.last_update_datetime = at
