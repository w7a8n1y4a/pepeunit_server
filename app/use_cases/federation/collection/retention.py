import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from app.entities.federation.enums import PeerCollectionStatus, PeerTrustStatus
from app.entities.federation.peer import Peer
from app.use_cases.federation.collection.checks import FederationAvailability
from app.use_cases.federation.collection.worker import CollectPeer
from app.use_cases.federation.peers.lookup import PeerLookup
from app.use_cases.federation.ports.collection import PeerStore
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.queries.filters import PeerQuery
from app.use_cases.shared.utc import UtcInstant


class RemoveStalePeers:
    def __init__(
        self,
        *,
        collect_peer: CollectPeer,
        federation_availability: FederationAvailability,
        peer_lookup: PeerLookup,
        peer_repository: PeerStore,
        rollback: Callable[[], None],
        runtime: InstanceConfiguration,
    ) -> None:
        self.collect_peer = collect_peer
        self.federation_availability = federation_availability
        self.peer_lookup = peer_lookup
        self.peer_repository = peer_repository
        self.rollback = rollback
        self.runtime = runtime

    async def execute(self) -> None:
        self.federation_availability.is_federation_enable()
        threshold = datetime.now(UTC) - timedelta(
            days=self.runtime.get().pu_instance_retention_days
        )
        count, peers = self.peer_repository.list(
            PeerQuery(trust_status=[PeerTrustStatus.TRUST.value])
        )
        for uuid in [peer.uuid for peer in peers]:
            try:
                await self.delete_stale_trusted(
                    self.peer_lookup.get_peer(uuid), threshold
                )
            except Exception:
                self.rollback()
                logging.exception("Failed to check stale peer %s", uuid)

    async def delete_stale_trusted(
        self, peer: Peer, threshold: datetime
    ) -> None:
        last_datetime = UtcInstant.aware(
            peer.last_success_datetime or peer.create_datetime
        )
        if last_datetime >= threshold:
            return
        peer = await self.collect_peer.execute(peer.uuid)
        if peer.last_collection_status != PeerCollectionStatus.SUCCESS.value:
            self.peer_repository.delete(peer.uuid)
