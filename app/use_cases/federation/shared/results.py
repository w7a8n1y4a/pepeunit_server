from dataclasses import dataclass

from app.entities.federation.enums import PeerCollectionStatus
from app.entities.federation.peer import Peer
from app.entities.repositories.enums import GitPlatform
from app.entities.shared.json_value import JsonValue
from app.use_cases.instances.shared.results import PublishedInstance


@dataclass(frozen=True, slots=True, kw_only=True)
class PublicRepository:
    url: str
    platform: GitPlatform


@dataclass(frozen=True, slots=True)
class CollectedPeer:
    state: dict[str, JsonValue]
    urls: list[str]
    repos: list[PublicRepository]
    last_ping: float


class PeerCollectionFailure(RuntimeError):
    def __init__(self, status: PeerCollectionStatus, message: str) -> None:
        self.status = status
        super().__init__(message)


@dataclass(frozen=True, slots=True, kw_only=True)
class InstanceCacheSnapshot:
    current: PublishedInstance
    repos: tuple[PublicRepository, ...]


@dataclass(frozen=True, slots=True, kw_only=True)
class VisiblePeers:
    total_count: int
    peers: list[Peer]


@dataclass(frozen=True, slots=True, kw_only=True)
class PeerAddresses:
    total_count: int
    urls: list[str]


@dataclass(frozen=True, slots=True, kw_only=True)
class PeerRepositories:
    total_count: int
    repos: list[PublicRepository]
