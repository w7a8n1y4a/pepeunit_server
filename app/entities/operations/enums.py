import enum


class OperationTaskStatus(str, enum.Enum):
    RUNNING = "Running"
    SUCCESS = "Success"
    ERROR = "Error"


class OperationTaskType(str, enum.Enum):
    INTEGRATION_TESTS = "IntegrationTests"
    SCAN_ALL_PEERS = "ScanAllPeers"
    SCAN_PEER = "ScanPeer"
    UPDATE_ALL_REPOS = "UpdateAllRepos"
    UPDATE_REPO = "UpdateRepo"
    UPDATE_UNITS_FIRMWARE = "UpdateUnitsFirmware"
    UPDATE_ALL_UNITS_FIRMWARE = "UpdateAllUnitsFirmware"
    REBOOT_INSTANCE = "RebootInstance"


class IntegrationTestsStatus(str, enum.Enum):
    SUCCESS = "Success"
    RUNNING = "Running"
    WARNING = "Warning"
    ERROR = "Error"
