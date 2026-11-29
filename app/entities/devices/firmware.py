from dataclasses import dataclass

from app.entities.devices.enums import FirmwareSelectionIssue


class InvalidFirmwareSelection(ValueError):
    def __init__(self, issue: FirmwareSelectionIssue) -> None:
        self.issue = issue
        super().__init__(issue.value)


@dataclass(frozen=True, slots=True, kw_only=True)
class FirmwareSelection:
    target_branch: str
    target_commit: str | None
    is_auto_update_unit: bool
    is_only_tag_update: bool
    is_compilable_unit: bool

    def validate_pin(self) -> None:
        if not self.is_auto_update_unit and (
            not self.target_branch or not self.target_commit
        ):
            raise InvalidFirmwareSelection(FirmwareSelectionIssue.MANUAL_PIN)

    def validate(self) -> None:
        self.validate_pin()
        if (
            self.is_compilable_unit
            and self.is_auto_update_unit
            and not self.is_only_tag_update
        ):
            raise InvalidFirmwareSelection(
                FirmwareSelectionIssue.COMPILED_TAGS_ONLY
            )
