from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class NamePolicy:
    alphabet: str

    MIN_LENGTH = 4
    MAX_LENGTH = 20

    def allows(self, value: str | None) -> bool:
        if (
            value is None
            or not self.MIN_LENGTH <= len(value) <= self.MAX_LENGTH
        ):
            return False
        return all(character in self.alphabet for character in value)
