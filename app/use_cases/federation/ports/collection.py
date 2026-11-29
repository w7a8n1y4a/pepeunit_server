import uuid as uuid_pkg
from typing import Protocol

from app.entities.federation.peer import Peer
from app.use_cases.federation.shared.results import (
    CollectedPeer,
    InstanceCacheSnapshot,
)
from app.use_cases.shared.queries.filters import PageRequest, PeerQuery


class PeerStore(Protocol):
    def create(self, obj: Peer) -> Peer: ...

    def delete(self, uuid: uuid_pkg.UUID) -> None: ...

    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> Peer | None: ...

    def is_unique_url(self, url: str) -> None: ...

    def list(self, filters: PeerQuery) -> tuple[int, list[Peer]]: ...

    def list_urls(self, filters: PageRequest) -> tuple[int, list[str]]: ...

    def update(self, uuid: uuid_pkg.UUID, obj: Peer) -> Peer: ...


class PeerCollector(Protocol):
    async def collect(self, current_url: str) -> CollectedPeer: ...


class InstanceSnapshots(Protocol):
    def get(self) -> InstanceCacheSnapshot: ...

    def update(self, snapshot: InstanceCacheSnapshot) -> None: ...
