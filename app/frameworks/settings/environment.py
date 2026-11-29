from dotenv import load_dotenv

from app.entities.instances.enums import BackendLogLevel, LogFormat
from app.frameworks.settings.runtime import Runtime
from app.frameworks.settings.values import (
    ClickHouseConnectionParams,
    Settings,
)
from app.frameworks.storage.postgres import PostgresDatabase

load_dotenv()

settings = Settings.load()
postgres = PostgresDatabase(
    settings.pu_sqlalchemy_database_url, settings.pu_worker_count
)
runtime = Runtime(postgres)

__all__ = [
    "BackendLogLevel",
    "ClickHouseConnectionParams",
    "LogFormat",
    "postgres",
    "runtime",
    "settings",
]
