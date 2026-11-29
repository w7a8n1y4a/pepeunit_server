import enum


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
