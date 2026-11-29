from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.name import NamePolicy
from app.use_cases.shared.errors import UnitGroupError


class UnitGroupNames:
    def __init__(self, *, name_policy: NamePolicy) -> None:
        self.name_policy = name_policy

    def validate_name(self, name: str) -> None:
        if not self.name_policy.allows(name):
            msg = "Name is not correct"
            raise UnitGroupError(msg, code=ErrorCode.UNIT_GROUP_NAME_INVALID)
