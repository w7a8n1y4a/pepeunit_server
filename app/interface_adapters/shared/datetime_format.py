from datetime import UTC, datetime


class UtcDatetime:
    OFFSET_SUFFIX = "+00:00"

    @classmethod
    def format_datetime(cls, value: datetime) -> str:
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        text = value.isoformat()
        if text.endswith(cls.OFFSET_SUFFIX):
            return f"{text[: -len(cls.OFFSET_SUFFIX)]}Z"
        return text
