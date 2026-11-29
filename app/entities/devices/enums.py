import enum


class UnitIOTypeEnum(str, enum.Enum):
    """
    UnitIO types for database
    """

    OUTPUT = "Output"
    INPUT = "Input"


class UnitIOCompatibilityIssue(str, enum.Enum):
    TYPE = "type"
    NULLABLE = "nullable"
    UNIT = "unit"
    RANGE = "range"
    LENGTH = "length"
    REQUIRED_FIELD = "required_field"
    EXTRA_FIELD = "extra_field"
    VARIANT = "variant"
    ENUM = "enum"


class UnitSchemaWarningKind(str, enum.Enum):
    ADDED = "added"
    REMOVED = "removed"
    CHANGED = "changed"
    TYPE_CHANGED = "type_changed"


class FirmwareSelectionIssue(enum.StrEnum):
    MANUAL_PIN = (
        "Unit updated manually requires branch and commit to be filled out"
    )
    COMPILED_TAGS_ONLY = (
        "Compiled units use only tags when updating automatically"
    )


class UnitFirmwareUpdateStatus(str, enum.Enum):
    """
    Unit update status
    """

    REQUEST_SENT = "RequestSent"
    ERROR = "Error"
    SUCCESS = "Success"
