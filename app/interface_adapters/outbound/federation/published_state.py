import threading

from app.entities.shared.error_codes import ErrorCode
from app.use_cases.federation.shared.results import InstanceCacheSnapshot
from app.use_cases.shared.errors import InstanceError


class InstanceCacheRepository:
    """Public instance state prepared for serving"""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._snapshot: InstanceCacheSnapshot | None = None

    def update(self, snapshot: InstanceCacheSnapshot) -> None:
        with self._lock:
            self._snapshot = snapshot

    def get(self) -> InstanceCacheSnapshot:
        with self._lock:
            if self._snapshot is None:
                msg = "Instance cache is not initialized"
                raise InstanceError(
                    msg, code=ErrorCode.INSTANCE_CACHE_NOT_INITIALIZED
                )
            return self._snapshot
