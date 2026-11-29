import uuid as uuid_pkg
from datetime import UTC, datetime

import pytest

from app.entities.devices.enums import FirmwareSelectionIssue
from app.entities.devices.firmware import InvalidFirmwareSelection
from app.entities.devices.unit import Unit, UnitRevision


@pytest.fixture
def device() -> Unit:
    timestamp = datetime.now(UTC)
    return Unit(
        name="controller",
        create_datetime=timestamp,
        last_update_datetime=timestamp,
        target_branch="main",
        repo_uuid=uuid_pkg.uuid4(),
    )


@pytest.mark.parametrize("commit", [None, ""], ids=["absent", "empty"])
def test_switch_to_manual_requires_an_explicit_pin(
    device: Unit, commit: str | None
) -> None:
    with pytest.raises(InvalidFirmwareSelection) as error:
        device.revise(
            UnitRevision(
                is_auto_update_unit=False, target_commit=commit, name="renamed"
            )
        )

    assert error.value.issue == FirmwareSelectionIssue.MANUAL_PIN
    assert device.name == "controller"
    assert device.is_auto_update_unit


def test_switch_to_auto_removes_the_manual_pin(device: Unit) -> None:
    pin = "a" * 40
    device.revise(UnitRevision(is_auto_update_unit=False, target_commit=pin))
    assert device.target_commit == pin
    assert not device.is_auto_update_unit

    device.revise(UnitRevision(is_auto_update_unit=True))
    device.select_manifest(is_compilable=False)

    assert device.is_auto_update_unit
    assert device.target_commit is None


def test_compiled_firmware_requires_tags_for_automatic_updates(
    device: Unit,
) -> None:
    device.revise(UnitRevision(is_only_tag_update=False))
    with pytest.raises(InvalidFirmwareSelection) as error:
        device.select_manifest(is_compilable=True)
    assert error.value.issue == FirmwareSelectionIssue.COMPILED_TAGS_ONLY

    device.revise(UnitRevision(is_only_tag_update=True))
    device.select_manifest(is_compilable=True)
    assert device.is_compilable_unit
