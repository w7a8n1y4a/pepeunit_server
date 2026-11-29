from dataclasses import dataclass

from app.entities.shared.error_codes import ErrorCode


@dataclass(frozen=True, slots=True, kw_only=True)
class DocumentIssue:
    path: tuple[str | int, ...]
    message: str
    code: ErrorCode | None = None


class DocumentError(ValueError):
    def __init__(
        self, message: str, issues: tuple[DocumentIssue, ...]
    ) -> None:
        self.issues = issues
        super().__init__(message)
