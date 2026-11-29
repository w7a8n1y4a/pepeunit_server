from typing import Protocol


class IconImages(Protocol):
    def generate(self, seed: str) -> bytes: ...

    def validate(self, image: bytes) -> None: ...
