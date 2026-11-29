"""Per-process copy of the instance_settings row.

Each gunicorn worker has its own object. The lock is local to this process.
The row is reloaded from Postgres every 5 seconds.
"""

import threading
import time

import httpx

from app.entities.instances.settings import InstanceSettings
from app.frameworks.storage.postgres import PostgresDatabase
from app.interface_adapters.outbound.postgres.instances.settings import (
    InstanceSettingsRepository,
)


class Runtime:
    REFRESH_SECONDS = 5

    def __init__(self, database: PostgresDatabase) -> None:
        self.database = database
        self.lock = threading.Lock()
        self.row: InstanceSettings | None = None
        self.loaded_at = 0.0

    def get(self) -> InstanceSettings:
        with self.lock:
            fresh = self.row is not None and (
                time.monotonic() - self.loaded_at < self.REFRESH_SECONDS
            )
            if fresh:
                return self.row

            self.row = self.read()
            self.loaded_at = time.monotonic()
            return self.row

    def http_timeout(self) -> httpx.Timeout:
        instance = self.get()
        return httpx.Timeout(
            float(instance.pu_instance_http_timeout),
            connect=float(instance.pu_instance_http_connect_timeout),
        )

    def invalidate(self) -> None:
        with self.lock:
            self.row = None
            self.loaded_at = 0.0

    def read(self) -> InstanceSettings:
        with self.database.session() as db:
            row = InstanceSettingsRepository(db).get(InstanceSettings.ROW_UUID)
            if row is None:
                msg = "instance_settings row is missing"
                raise RuntimeError(msg)
            return row
