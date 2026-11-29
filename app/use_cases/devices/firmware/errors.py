from app.entities.devices.enums import FirmwareSelectionIssue
from app.entities.devices.firmware import InvalidFirmwareSelection
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import UnitError


class FirmwareSelectionError(UnitError):
    CODES = {
        FirmwareSelectionIssue.MANUAL_PIN: ErrorCode.UNIT_MANUAL_UPDATE_BRANCH_COMMIT,
        FirmwareSelectionIssue.COMPILED_TAGS_ONLY: ErrorCode.UNIT_AUTOUPDATE_TAGS_ONLY,
    }

    def __init__(self, error: InvalidFirmwareSelection) -> None:
        super().__init__(str(error), code=self.CODES[error.issue])
