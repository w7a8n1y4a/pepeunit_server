import fcntl
import time
from pathlib import Path
from typing import TextIO


class ProcessFileLock:
    RETRY_SECONDS = 1

    @staticmethod
    def acquire(path: str | Path) -> TextIO | None:
        handle = open(path, "w")
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            handle.close()
            return None
        return handle

    @classmethod
    def wait_until_released(cls, path: str | Path) -> None:
        while True:
            handle = cls.acquire(path)
            if handle is not None:
                handle.close()
                return
            time.sleep(cls.RETRY_SECONDS)
