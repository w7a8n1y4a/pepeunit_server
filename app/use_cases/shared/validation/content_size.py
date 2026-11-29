from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import ApplicationError, ValidationError


def is_valid_content_size(
    content: str | bytes,
    max_size: int,
    *,
    code: ErrorCode,
    message: str,
    error_type: type[ApplicationError] = ValidationError,
) -> None:
    if len(content) <= max_size:
        return
    raise error_type(message, code=code)
