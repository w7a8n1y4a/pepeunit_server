import enum


class ReservedOutputBaseTopic(str, enum.Enum):
    """
    Booked output topics at Unit
    """

    STATE = "state"
    LOG = "log"


class BackendTopicCommand(str, enum.Enum):
    """
    Booked input topics at Unit
    """

    UPDATE = "Update"
    ENV_UPDATE = "EnvUpdate"
    IO_TOPICS_UPDATE = "IOTopicsUpdate"
    LOG_SYNC = "LogSync"
    RESET = "Reset"


class BackendTopicCommandKey(str, enum.Enum):
    COMMAND = "command"
    COMMIT_VERSION = "pu_commit_version"
    COMPILED_FIRMWARE_LINK = "compiled_firmware_link"


class ReservedInputBaseTopic(str, enum.Enum):
    """
    Booked input topics at Unit
    """

    UPDATE = "update"
    ENV_UPDATE = "env_update"
    IO_TOPICS_UPDATE = "io_topics_update"
    LOG_SYNC = "log_sync"
    RESET = "reset"


class MqttAction(str, enum.Enum):
    PUBLISH = "publish"
    SUBSCRIBE = "subscribe"


class MqttAuthorization(enum.StrEnum):
    ALLOW = "allow"
    DENY = "deny"


class MqttQos(int, enum.Enum):
    AT_MOST_ONCE = 0
    AT_LEAST_ONCE = 1
