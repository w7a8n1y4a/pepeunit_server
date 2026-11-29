from datetime import UTC, datetime


class TimestampDisplay:
    UNIX_TIMESTAMP_THRESHOLD = 1_000_000_000_000
    MILLISECONDS_PER_SECOND = 1000

    @staticmethod
    def format_datetime(value: datetime | None) -> str | None:
        return value.strftime("%Y-%m-%d %H:%M:%S") if value else None

    @classmethod
    def format_millis(cls, time: int | float) -> str:
        if isinstance(time, float):
            time = int(time)

        if time > cls.UNIX_TIMESTAMP_THRESHOLD:
            return cls.format_datetime(
                datetime.fromtimestamp(
                    time / cls.MILLISECONDS_PER_SECOND, tz=UTC
                )
            )
        seconds = time // cls.MILLISECONDS_PER_SECOND
        minutes = seconds // 60
        hours = minutes // 60
        days = hours // 24
        return f"{days}d {hours % 24:02}:{minutes % 60:02}:{seconds % 60:02}"


class MemoryDisplay:
    @staticmethod
    def byte_converter(size_in_bytes: float) -> str:
        units = ["B", "KB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB"]
        size = size_in_bytes

        for unit in units:
            if size < 1000:
                return f"{size:.2f} {unit}"
            size /= 1024

        return f"{size:.2f} YB"

    @staticmethod
    def calculate_flash_mem(
        statvfs: list[float],
    ) -> tuple[float, float, float]:
        _, f_frsize, f_blocks, f_bfree = (
            statvfs[0],
            statvfs[1],
            statvfs[2],
            statvfs[3],
        )

        total = f_blocks * f_frsize
        used = (f_blocks - f_bfree) * f_frsize
        free = f_bfree * f_frsize

        return total, free, used
