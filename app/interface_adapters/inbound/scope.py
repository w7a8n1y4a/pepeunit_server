from contextlib import AbstractContextManager
from typing import Protocol


class UseCases(Protocol):
    def resolve[Operation](self, operation: type[Operation]) -> Operation: ...


class UseCaseProvider(Protocol):
    def open(
        self,
        token: str | None = None,
        *,
        telegram: bool = False,
    ) -> AbstractContextManager[UseCases]: ...
