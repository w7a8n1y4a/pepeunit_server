import enum


class FirmwareArchiveFormat(str, enum.Enum):
    ZIP = "zip"
    TAR = "tar"
    TGZ = "tgz"


class StaticRepoFileName(str, enum.Enum):
    """
    Static files
    """

    UNIT_MANIFEST = "unit.yml"
    PEPEIGNORE = ".pepeignore"
    IO_TOPICS = "io_topics.yml"
    ENV = ".env"


class ReservedEnvVariableName(str, enum.Enum):
    """
    Reserved environment variable names in Unit
    """

    PU_DOMAIN = "PU_DOMAIN"
    PU_HTTP_TYPE = "PU_HTTP_TYPE"
    PU_APP_PREFIX = "PU_APP_PREFIX"
    PU_API_ACTUAL_PREFIX = "PU_API_ACTUAL_PREFIX"
    PU_MQTT_HOST = "PU_MQTT_HOST"
    PU_MQTT_PORT = "PU_MQTT_PORT"
    PU_MQTT_PING_INTERVAL = "PU_MQTT_PING_INTERVAL"
    PU_MQTT_KEEPALIVE = "PU_MQTT_KEEPALIVE"
    PU_AUTH_TOKEN = "PU_AUTH_TOKEN"
    PU_SECRET_KEY = "PU_SECRET_KEY"
    PU_ENCRYPT_KEY = "PU_ENCRYPT_KEY"
    PU_STATE_SEND_INTERVAL = "PU_STATE_SEND_INTERVAL"
    PU_MIN_LOG_LEVEL = "PU_MIN_LOG_LEVEL"
    PU_MAX_LOG_LENGTH = "PU_MAX_LOG_LENGTH"
    PU_COMMIT_VERSION = "PU_COMMIT_VERSION"
