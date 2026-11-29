from unittest.mock import Mock

import pytest

from app.entities.devices.enums import UnitIOCompatibilityIssue
from app.entities.devices.manifest.compatibility import UnitIOCompatibility
from app.entities.devices.manifest.contract import FieldKey, FieldType
from app.entities.devices.manifest.definition import FieldDeclaration
from app.entities.telemetry.measurement import MeasurementUnits


@pytest.mark.parametrize(
    ("output", "issue", "depends_on_value"),
    [
        (
            {FieldKey.TYPE: FieldType.STRING},
            UnitIOCompatibilityIssue.TYPE,
            False,
        ),
        (
            {FieldKey.TYPE: FieldType.INT, FieldKey.MIN: 11, FieldKey.MAX: 20},
            UnitIOCompatibilityIssue.RANGE,
            False,
        ),
        ({FieldKey.TYPE: FieldType.ANY}, None, True),
        (
            {FieldKey.TYPE: FieldType.INT, FieldKey.MIN: 0, FieldKey.MAX: 10},
            None,
            False,
        ),
    ],
    ids=["wrong-type", "disjoint-range", "runtime-value", "matching-range"],
)
def test_bounded_input_link_compatibility(
    output: FieldDeclaration,
    issue: UnitIOCompatibilityIssue | None,
    depends_on_value: bool,
) -> None:
    bounded = {FieldKey.TYPE: FieldType.INT, FieldKey.MIN: 0, FieldKey.MAX: 10}
    result = UnitIOCompatibility(Mock(spec=MeasurementUnits)).check_link(
        output, bounded
    )

    assert result.issue == issue
    assert result.depends_on_value is depends_on_value
    assert result.path == ()
