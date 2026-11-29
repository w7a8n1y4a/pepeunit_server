from pydantic_core import PydanticCustomError

from app.entities.shared.error_codes import ErrorCode


class PydanticValidationCodes:
    @staticmethod
    def coded(code: ErrorCode, message: str) -> PydanticCustomError:
        """Pydantic validator failure that keeps the numeric code."""
        error_type = f"{ErrorCode.validation_prefix}{int(code)}"
        return PydanticCustomError(error_type, message)

    @staticmethod
    def code_from_validation(error: dict, fallback: ErrorCode) -> ErrorCode:
        """The code stored by coded, or the fallback for pydantic's own type."""
        error_type = str(error.get("type", ""))
        prefix = ErrorCode.validation_prefix
        if not error_type.startswith(prefix):
            return fallback
        return ErrorCode(int(error_type.removeprefix(prefix)))
