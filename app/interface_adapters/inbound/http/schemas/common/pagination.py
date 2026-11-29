from dataclasses import dataclass, fields
from typing import ClassVar

from fastapi.params import Query

from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import ValidationError
from app.use_cases.shared.queries.filters import PageRequest


@dataclass(kw_only=True)
class BasePaginationRestMixin[Page: PageRequest]:
    QUERY_TYPE: ClassVar[type[Page]]
    offset: int = 0
    limit: int | None = None

    def checked_limit(self, maximum: int) -> int:
        limit = maximum if self.limit is None else self.limit

        if self.offset < 0:
            msg = "offset must be >= 0"
            raise ValidationError(msg, code=ErrorCode.PAGINATION_OFFSET)
        if limit < 0:
            msg = "limit must be >= 0"
            raise ValidationError(
                msg, code=ErrorCode.PAGINATION_LIMIT_NEGATIVE
            )
        if limit > maximum:
            msg = f"limit must be <= {maximum}"
            raise ValidationError(
                msg,
                code=ErrorCode.PAGINATION_LIMIT_TOO_LARGE,
            )
        return limit

    def to_query(self, maximum: int) -> Page:
        values = {}
        for field in fields(self):
            value = getattr(self, field.name)
            values[field.name] = (
                value.default if isinstance(value, Query) else value
            )
        values["limit"] = self.checked_limit(maximum)
        return self.QUERY_TYPE(**values)
