from app.use_cases.federation.ports.collection import (
    InstanceSnapshots,
    PeerStore,
)
from app.use_cases.federation.shared.results import (
    PeerAddresses,
    PeerRepositories,
    VisiblePeers,
)
from app.use_cases.shared.queries.filters import PageRequest, PeerQuery


class ListPublishedPeers:
    def __init__(self, *, peer_repository: PeerStore) -> None:
        self.peer_repository = peer_repository

    def execute(self, filters: PeerQuery) -> VisiblePeers:
        count, peers = self.peer_repository.list(filters)
        return VisiblePeers(total_count=count, peers=peers)


class ListPeerAddresses:
    def __init__(self, *, peer_repository: PeerStore) -> None:
        self.peer_repository = peer_repository

    def execute(self, filters: PageRequest) -> PeerAddresses:
        count, urls = self.peer_repository.list_urls(filters)
        return PeerAddresses(total_count=count, urls=urls)


class ListPublishedRepositories:
    def __init__(
        self, *, instance_cache_repository: InstanceSnapshots
    ) -> None:
        self.instance_cache_repository = instance_cache_repository

    def execute(self, filters: PeerQuery) -> PeerRepositories:
        count, page = filters.paginate(
            self.instance_cache_repository.get().repos
        )
        return PeerRepositories(total_count=count, repos=page)
