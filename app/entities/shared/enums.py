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

    PUBLIC = "Public"
    INTERNAL = "Internal"
    PRIVATE = "Private"

    @property
    def rank(self) -> int:
        return tuple(type(self)).index(self)
