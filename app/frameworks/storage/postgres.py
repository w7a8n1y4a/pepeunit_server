import json
import os
from collections.abc import Iterator
from contextlib import contextmanager

from fastapi.encoders import jsonable_encoder
from sqlalchemy import event
from sqlalchemy.engine import ExceptionContext
from sqlmodel import Session, create_engine


class PostgresDatabase:
    LOST_SYNC = "lost synchronization with server"
    MIN_POOL_SIZE = 5
    POOL_RECYCLE_SECONDS = 1800
    POOL_TIMEOUT_SECONDS = 10

    def __init__(self, url: str, workers: int) -> None:
        self.engine = create_engine(
            url,
            json_serializer=self.to_json,
            pool_pre_ping=True,
            pool_size=max(self.MIN_POOL_SIZE, workers * 2),
            max_overflow=max(self.MIN_POOL_SIZE, workers),
            pool_recycle=self.POOL_RECYCLE_SECONDS,
            pool_timeout=self.POOL_TIMEOUT_SECONDS,
        )
        os.register_at_fork(after_in_child=self.reset_pool)
        event.listen(self.engine, "handle_error", self.handle_error)

    def reset_pool(self) -> None:
        self.engine.dispose(close=False)

    @classmethod
    def handle_error(cls, context: ExceptionContext) -> None:
        original = context.original_exception
        if original is not None and cls.LOST_SYNC in str(original):
            context.is_disconnect = True

    @staticmethod
    def to_json(value: object) -> str:
        return json.dumps(jsonable_encoder(value))

    @contextmanager
    def session(self) -> Iterator[Session]:
        with Session(self.engine) as session:
            yield session
