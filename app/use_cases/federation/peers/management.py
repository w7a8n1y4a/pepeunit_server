import uuid as uuid_pkg
from datetime import UTC, datetime

from app.entities.federation.enums import PeerTrustStatus
from app.entities.federation.peer import Peer
from app.entities.identity.enums import AgentType, UserRole
from app.use_cases.federation.peers.lookup import PeerLookup
from app.use_cases.federation.peers.validation import PeerAddressesPolicy
from app.use_cases.federation.ports.collection import PeerStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.queries.filters import PeerQuery


class RegisterPeer:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        peer_addresses_policy: PeerAddressesPolicy,
        peer_repository: PeerStore,
    ) -> None:
        self.identity = identity
        self.peer_addresses_policy = peer_addresses_policy
        self.peer_repository = peer_repository

    def execute(self, url: str) -> Peer:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.ADMIN]
        )
        url = self.peer_addresses_policy.is_valid_url(url)
        self.peer_repository.is_unique_url(url)
        return self.peer_repository.create(
            Peer(
                url=url,
                trust_status=PeerTrustStatus.TRUST.value,
                create_datetime=datetime.now(UTC),
            )
        )


class ReadPeer:
    def __init__(
        self, *, identity: RequestIdentity, peer_lookup: PeerLookup
    ) -> None:
        self.identity = identity
        self.peer_lookup = peer_lookup

    def execute(self, uuid: uuid_pkg.UUID) -> Peer:
        self.identity.authorization.check_access([AgentType.USER])
        return self.peer_lookup.get_peer(uuid)


class ListPeers:
    def __init__(
        self, *, identity: RequestIdentity, peer_repository: PeerStore
    ) -> None:
        self.identity = identity
        self.peer_repository = peer_repository

    def execute(self, filters: PeerQuery) -> tuple[int, list[Peer]]:
        self.identity.authorization.check_access(
            [AgentType.BOT, AgentType.USER]
        )
        return self.peer_repository.list(filters)


class ChangePeerTrust:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        peer_addresses_policy: PeerAddressesPolicy,
        peer_lookup: PeerLookup,
        peer_repository: PeerStore,
    ) -> None:
        self.identity = identity
        self.peer_addresses_policy = peer_addresses_policy
        self.peer_lookup = peer_lookup
        self.peer_repository = peer_repository

    def execute(
        self, uuid: uuid_pkg.UUID, trust_status: PeerTrustStatus
    ) -> Peer:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.ADMIN]
        )
        peer = self.peer_lookup.get_peer(uuid)
        self.peer_addresses_policy.is_valid_trust_status(trust_status)
        peer.change_trust(trust_status)
        return self.peer_repository.update(peer.uuid, peer)


class RemovePeer:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        peer_lookup: PeerLookup,
        peer_repository: PeerStore,
    ) -> None:
        self.identity = identity
        self.peer_lookup = peer_lookup
        self.peer_repository = peer_repository

    def execute(self, uuid: uuid_pkg.UUID) -> None:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.ADMIN]
        )
        self.peer_repository.delete(self.peer_lookup.get_peer(uuid).uuid)
