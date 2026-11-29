import enum

from app.entities.operations.enums import OperationTaskType


class NotificationType(str, enum.Enum):
    """
    What a notification shows
    """

    INSTANCE_DAILY_STATE = "InstanceDailyState"
    INSTANCE_RESOURCE_LIMIT = "InstanceResourceLimit"
    UNIT_DAILY_SUMMARY = "UnitDailySummary"
    DATA_PIPE_ALERT = "DataPipeAlert"
    INTEGRATION_TESTS = OperationTaskType.INTEGRATION_TESTS.value
    SCAN_ALL_PEERS = OperationTaskType.SCAN_ALL_PEERS.value
    SCAN_PEER = OperationTaskType.SCAN_PEER.value
    UPDATE_ALL_REPOS = OperationTaskType.UPDATE_ALL_REPOS.value
    UPDATE_REPO = OperationTaskType.UPDATE_REPO.value
    UPDATE_UNITS_FIRMWARE = OperationTaskType.UPDATE_UNITS_FIRMWARE.value
    UPDATE_ALL_UNITS_FIRMWARE = (
        OperationTaskType.UPDATE_ALL_UNITS_FIRMWARE.value
    )
    REBOOT_INSTANCE = OperationTaskType.REBOOT_INSTANCE.value
