from datetime import UTC, datetime


class UtcInstant:
    @staticmethod
    def aware(value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @classmethod
    def naive(cls, value: datetime) -> datetime:
        return cls.aware(value).replace(tzinfo=None)
