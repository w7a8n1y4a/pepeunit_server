import enum


class OrderByDate(str, enum.Enum):
    asc = "asc"
    desc = "desc"


class OrderByText(str, enum.Enum):
    asc = "asc"
    desc = "desc"


class VisibilityLevel(str, enum.Enum):
    """
    Visibility level for all entities
    """

    # for all
    PUBLIC = "Public"
    # for all with auth at current Instance
    INTERNAL = "Internal"
    # for all with Permission at current Instance, by default - only for creator and created Unit
    PRIVATE = "Private"


class UserRole(str, enum.Enum):
    """
    Role User in Pepeunit
    """

    USER = "User"
    ADMIN = "Admin"
    OWNER = "Owner"


class UserStatus(str, enum.Enum):
    """
    Status User in Pepeunit
    """

    ACTIVE = "Active"
    BLOCKED = "Blocked"


class ApiE2EEnvironment(str, enum.Enum):
    BASE_URL = "PU_TEST_API_E2E_BASE_URL"
    BOOTSTRAPPED = "PU_TEST_API_E2E_BOOTSTRAPPED"
    OWNER_TOKEN = "PU_TEST_API_E2E_OWNER_TOKEN"
    BACKEND_TOKEN = "PU_TEST_API_E2E_BACKEND_TOKEN"
    CLEAR_DATA = "PU_TEST_API_E2E_CLEAR_DATA"
    UNIVERSAL_REPO = "PU_TEST_API_E2E_UNIVERSAL_REPO_URL"
    GITHUB_REPO = "PU_TEST_API_E2E_GITHUB_PUBLIC_REPO_URL"
    GITLAB_REPO = "PU_TEST_API_E2E_GITLAB_PUBLIC_REPO_URL"
    PRIVATE_REPO = "PU_TEST_API_E2E_PRIVATE_REPO_JSON"
    GRAFANA_USER = "PU_GRAFANA_ADMIN_USER"
    GRAFANA_PASSWORD = "PU_GRAFANA_ADMIN_PASSWORD"


class AgentType(str, enum.Enum):
    """
    Agent type in the Pepeunit system
    """

    BOT = "Bot"
    USER = "User"
    UNIT = "Unit"
    BACKEND = "Backend"
    GRAFANA = "Grafana"
    GRAFANA_UNIT_IO = "GrafanaUnitIO"


class IconEntityType(str, enum.Enum):
    """Entity that an icon is linked to."""

    USER = "User"
    UNIT = "Unit"
    UNIT_GROUP = "UnitGroup"
    INSTANCE = "Instance"


class AgentStatus(str, enum.Enum):
    """
    Status of an agent. Users are Active or Blocked. Other agents stay
    Verified while they are allowed to act.
    """

    ACTIVE = "Active"
    UNVERIFIED = "Unverified"
    VERIFIED = "Verified"
    BLOCKED = "Blocked"


class OwnershipType(str, enum.Enum):
    """
    Ownership rules type
    """

    CREATOR = "Creator"
    UNIT = "Unit"
    UNIT_TO_INPUT_NODE = "UnitToInputNode"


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


class UnitFirmwareUpdateStatus(str, enum.Enum):
    """
    Unit update status
    """

    REQUEST_SENT = "RequestSent"
    ERROR = "Error"
    SUCCESS = "Success"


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


class SchemaFileName(str, enum.Enum):
    DICTIONARY = "dictionary.yml"


class ManifestContractVersion(str, enum.Enum):
    V1 = "v1"


class UnitExecutionType(str, enum.Enum):
    INTERPRETED = "interpreted"
    COMPILED = "compiled"


class FieldKey(str, enum.Enum):
    SEARCH = "search"
    TYPE = "type"
    EXECUTION_TYPE = "execution_type"
    PLATFORMS = "platforms"
    CONTRACT_VERSION = "contract_version"
    ENV = "env"
    INPUT = "input"
    OUTPUT = "output"
    OPTIONAL = "optional"
    NULLABLE = "nullable"
    EXTRA = "extra"
    CODEC = "codec"
    QOS = "qos"
    ROUTING = "routing"
    FIELDS = "fields"
    ITEMS = "items"
    VARIANTS = "variants"
    MIN = "min"
    MAX = "max"
    UNIT = "unit"
    MAX_BYTES = "max_bytes"
    MAX_LENGTH = "max_length"
    MIN_ITEMS = "min_items"
    MAX_ITEMS = "max_items"
    FORMAT = "format"
    ENUM = "enum"
    ACTION = "action"
    DATA = "data"
    DEFAULT = "default"
    EXAMPLE = "example"
    SECRET = "secret"


class ManifestDocKey(str, enum.Enum):
    VIDEO = "video"
    PREVIEW = "preview"
    LINK = "link"
    SCHEMA = "schema"
    IMAGES = "images"
    MODELS = "models"
    ALGORITHM = "algorithm"
    INSTALLATION = "installation"


class FieldType(str, enum.Enum):
    BOOL = "bool"
    INT = "int"
    FLOAT = "float"
    STRING = "string"
    OBJECT = "object"
    ARRAY = "array"
    ANY = "any"
    BYTES = "bytes"


class PayloadCodec(str, enum.Enum):
    JSON = "json"
    UTF8 = "utf8"
    RAW = "raw"


class OutputRouting(str, enum.Enum):
    BROADCAST = "broadcast"
    SELECTED_LINK = "selected-link"


class FieldFormat(str, enum.Enum):
    UUID = "uuid"


class MqttAction(str, enum.Enum):
    PUBLISH = "publish"
    SUBSCRIBE = "subscribe"


class MqttQos(int, enum.Enum):
    AT_MOST_ONCE = 0
    AT_LEAST_ONCE = 1


class FirmwareArchiveFormat(str, enum.Enum):
    ZIP = "zip"
    TAR = "tar"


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


class CommandNames(str, enum.Enum):
    """
    Commands supported by the bot
    """

    START = "start"
    HELP = "help"
    REPO = "repo"
    UNIT = "unit"
    INFO = "info"
    VERIFICATION = "verification"
    DASHBOARD = "dashboard"
    PEERS = "peers"
    ALERTS = "alerts"
    CONTROL = "control"


class TelegramCallback(enum.StrEnum):
    NOOP = "noop"
    PREV_PAGE = "prev_page"
    NEXT_PAGE = "next_page"
    BACK = "back"
    SEARCH = "search"
    CLEAR_SEARCH = "clear_search"
    TOGGLE = "toggle"
    ITEM = "uuid"
    ACTION = "decres"
    UNIT = "unit"
    LOG = "log"


class TelegramFilter(enum.StrEnum):
    MINE = "mine"


class TelegramStateKey(enum.StrEnum):
    MENU = "telegram_commands"
    VIEW = "telegram_view"
    VERIFICATION_CODE = "telegram_link"


class TelegramBotMode(str, enum.Enum):
    WEBHOOK = "webhook"
    POLLING = "pooling"


class FrontendEntityPath(enum.StrEnum):
    REPO = "repo"
    UNIT = "unit"
    UNIT_IO = "unit-node"
    DASHBOARD = "dashboard"


class EntityNames(str, enum.Enum):
    """
    Commands supported by the bot
    """

    REPO = "Repo"
    UNIT = "Unit"
    UNIT_IO = "UnitIO"
    UNIT_LOG = "UnitLog"
    DASHBOARD = "Dashboard"
    PEER = "Peer"
    NOTIFICATION = "Notification"
    CONTROL = "Control"


class DecreesNames(str, enum.Enum):
    """
    Commands supported by the bot
    """

    RELATED_UNIT = "RelatedUnit"
    LOCAL_UPDATE = "LocalUpdate"
    SCAN = "Scan"
    SCAN_ALL = "ScanAll"
    INTEGRATION_TESTS = "IntegrationTests"
    UPDATE_ALL_REPOS = "UpdateAllRepos"
    UPDATE_ALL_UNITS_FIRMWARE = "UpdateAllUnitsFirmware"
    GET_ENV = "GetEnv"
    TAR = "Tar"
    TGZ = "Tgz"
    ZIP = "Zip"


class PermissionEntities(str, enum.Enum):
    """
    Types of entities to which accesses are assigned
    """

    USER = "User"
    UNIT = "Unit"
    UNIT_IO = "UnitIO"


class GitPlatform(str, enum.Enum):
    """
    Types git platforms
    """

    GITLAB = "Gitlab"
    GITHUB = "Github"


class LogLevel(str, enum.Enum):
    """
    Types of log levels
    """

    DEBUG = "Debug"
    INFO = "Info"
    WARNING = "Warning"
    ERROR = "Error"
    CRITICAL = "Critical"


class DataPipeStatus(str, enum.Enum):
    """
    Types of state data pipeline
    """

    ACTIVE = "Active"
    INACTIVE = "Inactive"
    ERROR = "Error"


class MessageProcessorStream(str, enum.Enum):
    NAME = "backend_message_processor"
    RELOAD = "reload"


class DataPipeStage(str, enum.Enum):
    """
    Stages data pipeline
    """

    ACTIVE_PERIOD = "ActivePeriod"
    FILTERS = "Filters"
    TRANSFORMATIONS = "Transformations"
    PROCESSING_POLICY = "ProcessingPolicy"
    ALERTS = "Alerts"


class ActivePeriodType(str, enum.Enum):
    PERMANENT = "Permanent"
    FROM_DATE = "FromDate"
    TO_DATE = "ToDate"
    DATE_RANGE = "DateRange"


class TypeInputValue(str, enum.Enum):
    TEXT = "Text"
    NUMBER = "Number"


class FilterTypeValueFiltering(str, enum.Enum):
    WHITELIST = "WhiteList"
    BLACKLIST = "BlackList"


class FilterTypeValueThreshold(str, enum.Enum):
    MIN = "Min"
    MAX = "Max"
    RANGE = "Range"


class DataPipeTransformationField(str, enum.Enum):
    MULTIPLICATION_RATIO = "multiplication_ratio"
    ROUND_DECIMAL_POINT = "round_decimal_point"
    SLICE_START = "slice_start"
    SLICE_END = "slice_end"


class ProcessingPolicyType(str, enum.Enum):
    LAST_VALUE = "LastValue"
    N_RECORDS = "NRecords"
    TIME_WINDOW = "TimeWindow"
    AGGREGATION = "Aggregation"


class AggregationFunctions(str, enum.Enum):
    AVG = "Avg"
    MIN = "Min"
    MAX = "Max"
    SUM = "Sum"


class DatasourceFormat(str, enum.Enum):
    TIME_SERIES = "timeseries"


class RepoStatus(str, enum.Enum):
    """
    Types of state Repo
    """

    UPDATED = "Updated"
    PROCESSING = "Processing"
    ERROR = "Error"


class CredentialStatus(str, enum.Enum):
    """
    Types of state CredentialStatus
    """

    VALID = "Valid"
    NOT_VERIFIED = "NotVerified"
    ERROR = "Error"


class RepoType(str, enum.Enum):
    """
    Types of log levels
    """

    PRIVATE = "Private"
    PUBLIC = "Public"


class GrafanaUserRole(str, enum.Enum):
    """
    Role User for Grafana
    """

    VIEWER = "Viewer"
    EDITOR = "Editor"
    ADMIN = "Admin"


class CookieName(str, enum.Enum):
    """
    All Cookies names
    """

    PEPEUNIT_GRAFANA = "PepeunitGrafana"


class DashboardPanelTypeEnum(str, enum.Enum):
    """
    All dashboard panel types
    """

    # Regular graph
    TIME_SERIES = "timeseries"
    # Bar graph
    BAR_CHART = "barchart"
    # Single value without a graph
    STAT = "stat"
    # Speedometer, has a minimum and a maximum, calculated automatically from the selection
    GAUGE = "gauge"
    # Like gauge, but as a bar
    BAR_GAUGE = "bargauge"
    # Table
    TABLE = "table"
    # Segmented donut
    PIE_CHART = "piechart"
    # Categorizing, like heatmap, but allows setting a threshold value
    STATE_TIMELINE = "state-timeline"
    # Regular heatmap, data source covers all data
    HEATMAP = "heatmap"
    # Similar to state-timeline, but differs at least in merging dates
    STATUS_HISTORY = "status-history"
    # View distributions in selections
    HISTOGRAM = "histogram"
    # Text in md format
    TEXT = "text"
    # List of alerts
    ALERT_LIST = "alertlist"
    # Allows making a set of links to existing dashboards
    DASHBOARD_LIST = "dashlist"
    # News in rss format
    NEWS = "news"
    # List with filtering support
    ANNOTATION_LIST = "annolist"
    # Stock market chart
    CANDLESTICK = "candlestick"
    # Canvas for drawing
    CANVAS = "canvas"
    # Displays folder-like structures well
    FLAME_GRAPH = "flamegraph"
    # World map
    GEOMAP = "geomap"
    # Logs
    LOGS = "logs"
    # Proper heatmap, 24 hours by days
    HOURLY_HEATMAP = "marcusolsson-hourly-heatmap-panel"
    # Graphs
    NODE_GRAPH = "nodeGraph"
    # Like request execution time in the browser console
    TRACES = "traces"
    # Like timeseries, but numbers instead of time
    TREND = "trend"
    # Scatter plot
    XY_CHART = "xychart"


class DashboardStatus(str, enum.Enum):
    """
    Types of state Dashboard sync
    """

    SUCCESS = "Success"
    PROCESSING = "Processing"
    ERROR = "Error"


class PeerTrustStatus(str, enum.Enum):
    TRUST = "Trust"
    PENDING = "Pending"
    BLOCKING = "Blocking"


class PeerCollectionStatus(str, enum.Enum):
    SUCCESS = "Success"
    TIMEOUT = "Timeout"
    ERROR = "Error"
    BLOCKING = "Blocking"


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


class CacheKey(str, enum.Enum):
    INSTANCE_METRICS = "InstanceMetrics"
    INSTANCE_METRICS_PUBLIC = "InstanceMetricsPublic"


class LogporterMetric(enum.StrEnum):
    CPU_CORES = "docker_cpu_total_number"
    CPU_SECONDS = "docker_cpu_usage_total"
    MEMORY_TOTAL = "docker_memory_total"
    MEMORY_USAGE = "docker_memory_usage"
    NETWORK_RECEIVED = "docker_network_received_bytes"
    NETWORK_TRANSMITTED = "docker_network_transmit_bytes"


class InstanceResourceMetric(enum.StrEnum):
    CPU = "CPU"
    RAM = "RAM"
    NETWORK_WIDTH = "Network speed"
    POSTGRESQL = "PostgreSQL"
    CLICKHOUSE = "ClickHouse"
    MONTHLY_TRAFFIC = "Monthly traffic"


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


class FileLock(str, enum.Enum):
    INIT = "tmp/init_lock.lock"
    MQTT_RUN = "tmp/mqtt_run_lock.lock"
    UPDATE_REPOS = "tmp/update_repos.lock"
    UPDATE_REPO = "tmp/update_repo.lock"
    COLLECT_PEERS = "tmp/collect_peers.lock"
    INSTANCE_RESOURCES = "tmp/instance_resources.lock"
    NOTIFICATION_SCHEDULE = "tmp/notification_schedule.lock"
    NOTIFICATION_PROCESS = "tmp/notification_process.lock"
    DATA_PIPE_ALERT_CLEANUP = "tmp/data_pipe_alert_cleanup.lock"


class ErrorEntity(str, enum.Enum):
    """Entity that owns an error-code domain. The first letter picks the band."""

    ACCESS = "Access"
    CIPHER = "Cipher"
    DASHBOARD = "Dashboard"
    DATA_PIPE = "DataPipe"
    FEATURE_FLAG = "FeatureFlag"
    GIT_PLATFORM = "GitPlatform"
    GIT_REPO = "GitRepo"
    GRAFANA = "Grafana"
    ICON = "Icon"
    INSTANCE = "Instance"
    LINK = "Link"
    MQTT = "Mqtt"
    NOTIFICATION = "Notification"
    OPERATION_TASK = "OperationTask"
    PAGINATION = "Pagination"
    PEER = "Peer"
    PERMISSION = "Permission"
    README = "Readme"
    REPO = "Repo"
    UNIT = "Unit"
    UNIT_GROUP = "UnitGroup"
    UNIT_IO = "UnitIO"
    USER = "User"


class NotFoundEntity(str, enum.Enum):
    """Name passed to is_valid_object when the record is missing."""

    USER = "User"
    UNIT = "Unit"
    UNIT_IO = "UnitIO"
    UNIT_GROUP = "UnitGroup"
    UNIT_GROUP_UNIT = "UnitGroupUnit"
    LINK = "Link"
    REPO = "Repo"
    DASHBOARD = "Dashboard"
    DASHBOARD_PANEL = "DashboardPanel"
    PANELS_UNIT_IOS = "PanelsUnitIOs"
    ICON = "Icon"
    NOTIFICATION = "Notification"
    PEER = "Peer"
    INSTANCE_SETTINGS = "InstanceSettings"
    PERMISSION = "Permission"
    OPERATION_TASK = "OperationTask"
    COMMIT = "Commit"
    RELEASES = "Releases"
    VERIFICATION_CODE = "VerificationCode"


class UuidEntity(str, enum.Enum):
    """Name passed to is_valid_uuid."""

    UNIT = "Unit"
    UNIT_IO = "UnitIO"
    UNIT_GROUP = "UnitGroup"
    USER = "User"
    REPO = "Repo"
    DASHBOARD = "Dashboard"
    PERMISSION_AGENT = "PermissionAgent"
    PERMISSION_RESOURCE = "PermissionResource"
    UNIT_IO_INPUT = "UnitIOInput"
    UNIT_IO_OUTPUT = "UnitIOOutput"


class JsonPayload(str, enum.Enum):
    """Name passed to is_valid_json."""

    DATA_PIPE_CONFIG = "DataPipe config"
    UNIT_IO_STATE = "UnitIO state"
    CIPHER_ENV = "Cipher env"
    RELEASES_FOR_COMPILE_REPO = "releases for compile repo"
    RELEASES_FOR_COMPILE_REPO_TITLE = "Releases for compile repo"
    CIPHER_CREDENTIALS_PRIVATE_REPOSITORY = (
        "Cipher credentials private repository"
    )
    OLD_CREDENTIALS_STRUCT = "Old credentials struct"
    PRIVATE_REPO = "Private Repo"
    UNIT_ENV = "Unit settings"
