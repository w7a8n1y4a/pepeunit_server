from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.name import NamePolicy
from app.use_cases.shared.errors import UnitError


class UnitNames:
    def __init__(self, *, name_policy: NamePolicy) -> None:
        self.name_policy = name_policy

    def validate_name(self, name: str) -> None:
        if not self.name_policy.allows(name):
            msg = "Name is not correct"
            raise UnitError(msg, code=ErrorCode.UNIT_NAME_INVALID)
