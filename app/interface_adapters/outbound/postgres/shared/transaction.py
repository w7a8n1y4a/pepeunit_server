from collections.abc import Callable
from types import TracebackType
from typing import Self

from sqlalchemy.exc import IntegrityError
from sqlmodel import Session


class PostgresUnitOfWork:
    def __init__(
        self,
        session: Session,
        translate_conflict: Callable[[IntegrityError], None],
    ) -> None:
        self.session = session
        self.translate_conflict = translate_conflict

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if error is not None:
            self.session.rollback()
            if isinstance(error, IntegrityError):
                self.translate_conflict(error)
            return
        try:
            self.session.commit()
        except IntegrityError as conflict:
            self.session.rollback()
            self.translate_conflict(conflict)
            raise
        except Exception:
            self.session.rollback()
            raise
