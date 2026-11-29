import uuid as uuid_pkg

from app.entities.federation.peer import Peer
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.federation.ports.collection import PeerStore
from app.use_cases.shared.validation.values import is_valid_object


class PeerLookup:
    def __init__(self, *, peer_repository: PeerStore) -> None:
        self.peer_repository = peer_repository

    def get_peer(self, uuid: uuid_pkg.UUID) -> Peer:
        peer = self.peer_repository.get(uuid)
        is_valid_object(peer, NotFoundEntity.PEER)
        return peer
