import enum


class PeerTrustStatus(str, enum.Enum):
    TRUST = "Trust"
    PENDING = "Pending"
    BLOCKING = "Blocking"


class PeerCollectionStatus(str, enum.Enum):
    SUCCESS = "Success"
    TIMEOUT = "Timeout"
    ERROR = "Error"
    BLOCKING = "Blocking"
