from dataclasses import dataclass
from fractions import Fraction
from typing import Protocol


@dataclass(frozen=True, slots=True)
class UCUMConversion:
    scale: Fraction = Fraction(1)
    offset: Fraction = Fraction(0)

    def apply(self, value: Fraction) -> Fraction:
        return self.scale * value + self.offset


class MeasurementUnits(Protocol):
    def conversion(
        self, source: str, target: str
    ) -> UCUMConversion | None: ...
