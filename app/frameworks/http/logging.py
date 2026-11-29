import logging
import re
from logging.config import dictConfig

from pythonjsonlogger import jsonlogger

from app.entities.instances.enums import BackendLogLevel, LogFormat
from app.frameworks.settings.environment import runtime


class PepeunitJsonFormatter(jsonlogger.JsonFormatter):
    FIELD_MAPPING = {
        "asctime": "time",
        "levelname": "level",
        "name": "logger",
        "message": "message",
    }

    FIELD_ORDER = [
        "time",
        "level",
        "logger",
        "message",
        "traceback",
    ]

    def add_fields(self, log_record, record, message_dict) -> None:
        super().add_fields(log_record, record, message_dict)

        self.add_traceback(log_record, record)
        self.normalize_uvicorn_access(log_record, record)
        self.remap_and_order_fields(log_record)

    @staticmethod
    def add_traceback(log_record, record) -> None:
        if not record.exc_info:
            return

        formatter = logging.Formatter()
        try:
            traceback_str = formatter.formatException(record.exc_info)
        except Exception:
            traceback_str = None

        if traceback_str:
            log_record["traceback"] = traceback_str

        log_record.pop("exc_info", None)

    @staticmethod
    def normalize_uvicorn_access(log_record, record) -> None:
        if getattr(record, "name", None) != "uvicorn.access":
            return

        msg = log_record.get("message")
        if not isinstance(msg, str):
            return

        pattern = re.compile(
            r"^(?P<client_ip>[^:]+):\d+\s+-\s+"
            r'"(?P<method>[A-Z]+)\s+(?P<path>[^ ]+)\s+HTTP/(?P<http_version>[^"]+)"\s+'
            r"(?P<status_code>\d+)\s*"
        )

        m = pattern.match(msg)
        if m:
            log_record["client_ip"] = m.group("client_ip")
            log_record["http_method"] = m.group("method")
            log_record["http_path"] = m.group("path")
            log_record["http_version"] = m.group("http_version")
            log_record["http_status_code"] = int(m.group("status_code"))

            log_record["message"] = (
                f"{m.group('method')} {m.group('path')} {m.group('status_code')}"
            )
            return

        normalized = re.sub(r"^([^:]+):\d+(\s+-\s+)", r"\1\2", msg)
        log_record["message"] = normalized

    def remap_and_order_fields(self, log_record) -> None:
        for old_key, new_key in self.FIELD_MAPPING.items():
            if old_key in log_record and new_key not in log_record:
                log_record[new_key] = log_record.pop(old_key)

        ordered: dict = {}
        for key in self.FIELD_ORDER:
            if key in log_record:
                ordered[key] = log_record[key]

        for key, value in log_record.items():
            if key not in ordered:
                ordered[key] = value

        log_record.clear()
        log_record.update(ordered)


class UvicornAccessFilter(logging.Filter):
    """Drop the caller address. It is a container on this network, and the port changes every call."""

    _client = re.compile(r"^[^\s:]+:\d+ - ")

    def filter(self, record: logging.LogRecord) -> bool:
        if record.name != "uvicorn.access":
            return True

        try:
            msg = record.getMessage()
        except Exception:
            return True

        if not isinstance(msg, str):
            return True

        trimmed = self._client.sub("", msg, count=1)
        if trimmed != msg:
            record.msg = trimmed
            record.args = ()
        return True


class ServerLogging:
    @staticmethod
    def build_formatters(log_format: str) -> dict:
        if log_format == LogFormat.PLAIN.value:
            plain_format = (
                "%(levelname)s - %(asctime)s - %(name)s - %(message)s"
            )
            return {
                LogFormat.PLAIN.value: {
                    "format": plain_format,
                }
            }

        json_format = (
            "%(asctime)s %(levelname)s %(name)s %(message)s %(funcName)s"
        )

        return {
            LogFormat.JSON.value: {
                "class": "app.frameworks.http.logging.PepeunitJsonFormatter",
                "format": json_format,
            },
        }

    @staticmethod
    def psycopg_dsn(url: str) -> str:
        for prefix in ("postgresql+psycopg2://", "postgresql+asyncpg://"):
            if url.startswith(prefix):
                return "postgresql://" + url.removeprefix(prefix)
        return url

    @classmethod
    def read_instance_log_settings(cls) -> tuple[str, str] | None:
        """Owner level and format. The socket is closed before return.

        Gunicorn imports this module in the master, then forks. A pooled
        connection would be copied into every worker.
        """
        import psycopg2

        from app.entities.instances.settings import InstanceSettings
        from app.frameworks.settings.environment import settings

        try:
            connection = psycopg2.connect(
                cls.psycopg_dsn(settings.pu_sqlalchemy_database_url),
                connect_timeout=5,
            )
        except psycopg2.Error:
            return None

        row = None
        try:
            connection.autocommit = True
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT pu_instance_log_min_level, pu_instance_log_format "
                    "FROM instance_settings WHERE uuid = %s",
                    (str(InstanceSettings.ROW_UUID),),
                )
                row = cursor.fetchone()
        except psycopg2.Error:
            return None
        finally:
            connection.close()

        if not row:
            return None
        level, log_format = row
        known_levels = {item.value for item in BackendLogLevel}
        known_formats = {item.value for item in LogFormat}
        if level not in known_levels or log_format not in known_formats:
            return None
        return level, log_format

    @classmethod
    def build(
        cls,
        raw_level: str | None = None,
        log_format: str | None = None,
    ) -> dict:
        if raw_level is None or log_format is None:
            stored = cls.read_instance_log_settings()
            if stored is not None:
                stored_level, stored_format = stored
                if raw_level is None:
                    raw_level = stored_level
                if log_format is None:
                    log_format = stored_format
        if raw_level is None:
            raw_level = BackendLogLevel.INFO.value
        if log_format is None:
            log_format = LogFormat.JSON.value

        formatter_name = log_format

        return {
            "version": 1,
            "disable_existing_loggers": False,
            "filters": {
                "uvicorn_access": {
                    "()": "app.frameworks.http.logging.UvicornAccessFilter",
                },
            },
            "formatters": cls.build_formatters(log_format),
            "handlers": {
                "stdout": {
                    "class": "logging.StreamHandler",
                    "formatter": formatter_name,
                    "filters": ["uvicorn_access"],
                },
            },
            "root": {
                "level": raw_level,
                "handlers": ["stdout"],
            },
            "loggers": {
                "gunicorn": {
                    "level": raw_level,
                    "handlers": ["stdout"],
                    "propagate": False,
                },
                "gunicorn.error": {
                    "level": raw_level,
                    "handlers": ["stdout"],
                    "propagate": False,
                },
                "gunicorn.access": {
                    "level": raw_level,
                    "handlers": ["stdout"],
                    "propagate": False,
                },
                "uvicorn": {
                    "level": raw_level,
                    "handlers": ["stdout"],
                    "propagate": False,
                },
                "uvicorn.error": {
                    "level": raw_level,
                    "handlers": ["stdout"],
                    "propagate": False,
                },
                "uvicorn.access": {
                    "level": raw_level,
                    "handlers": ["stdout"],
                    "propagate": False,
                },
                "alembic": {
                    "level": raw_level,
                    "handlers": ["stdout"],
                    "propagate": False,
                },
                "httpx": {
                    "level": raw_level,
                    "handlers": ["stdout"],
                    "propagate": False,
                },
            },
        }

    @classmethod
    def apply_instance_settings(cls) -> None:
        row = runtime.get()
        dictConfig(
            cls.build(
                row.pu_instance_log_min_level,
                row.pu_instance_log_format,
            )
        )
        logging.getLogger(__name__)
