import enum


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


class PermissionEntities(str, enum.Enum):
    """
    Types of entities to which accesses are assigned
    """

    USER = "User"
    UNIT = "Unit"
    UNIT_IO = "UnitIO"
