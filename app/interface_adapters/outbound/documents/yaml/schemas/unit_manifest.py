from re import Pattern
from typing import Self

from pydantic import BaseModel, Field, FiniteFloat, model_validator

from app.entities.devices.manifest.definition import (
    FieldDeclarations,
    ManifestDefaults,
    ManifestDocs,
)
from app.entities.devices.manifest.definition import (
    ManifestDictionary as Dictionary,
)
from app.entities.devices.manifest.definition import (
    ManifestNamePatterns as NamePatterns,
)
from app.entities.devices.manifest.definition import ManifestSearch as Search
from app.entities.devices.manifest.definition import (
    ManifestTypeLimits as TypeLimits,
)
from app.entities.devices.manifest.definition import (
    MeasurementStandard as Standard,
)
from app.entities.devices.manifest.definition import (
    NumericTypeLimits as Limits,
)
from app.entities.devices.manifest.definition import (
    UnitDefinition as Definition,
)
from app.interface_adapters.shared.manifest import ManifestSearch


class ManifestContractHeader(BaseModel):
    contract_version: str = Field(pattern=r"^v[0-9]+(?:\.[0-9]+)?$")


class UnitManifestDocument(ManifestContractHeader):
    search: ManifestSearch
    docs: ManifestDocs = Field(default_factory=dict)
    env: FieldDeclarations = Field(default_factory=dict)
    input: FieldDeclarations = Field(default_factory=dict)
    output: FieldDeclarations = Field(default_factory=dict)

    def to_entity(self) -> Definition:
        values = self.model_dump(exclude={"search"})
        return Definition(search=Search(**self.search.model_dump()), **values)


class MeasurementStandard(BaseModel):
    standard: str
    version: str


class ManifestNamePatterns(BaseModel):
    io: Pattern[str]
    env: Pattern[str]


class NumericTypeLimits[T: (int, float)](BaseModel):
    min: T
    max: T

    @model_validator(mode="after")
    def validate_order(self) -> Self:
        if self.min > self.max:
            msg = "Upper limit must not be less than lower limit"
            raise ValueError(msg)
        return self


class ManifestTypeLimits(BaseModel):
    int: NumericTypeLimits[int]
    float: NumericTypeLimits[FiniteFloat]


class DictionaryManifestDocument(ManifestContractHeader):
    name_patterns: ManifestNamePatterns
    type_limits: ManifestTypeLimits
    unit_types: list[str]
    execution_types: list[str]
    types: list[str]
    platforms: list[str]
    formats: list[str]
    routing: list[str]
    units_of_measurement: MeasurementStandard
    env: FieldDeclarations
    input: FieldDeclarations
    output: FieldDeclarations
    defaults: ManifestDefaults

    def to_entity(self) -> Dictionary:
        config = self.model_dump(
            exclude={"name_patterns", "type_limits", "units_of_measurement"}
        )
        return Dictionary(
            name_patterns=NamePatterns(**self.name_patterns.model_dump()),
            type_limits=TypeLimits(
                int=Limits(**self.type_limits.int.model_dump()),
                float=Limits(**self.type_limits.float.model_dump()),
            ),
            units_of_measurement=Standard(
                **self.units_of_measurement.model_dump()
            ),
            **config,
        )
