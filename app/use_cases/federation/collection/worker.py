import asyncio
import logging
import random
import uuid as uuid_pkg
from datetime import UTC, datetime

from app.entities.federation.enums import PeerCollectionStatus, PeerTrustStatus
from app.entities.federation.peer import Peer
from app.use_cases.federation.collection.checks import FederationAvailability
from app.use_cases.federation.collection.discovery import (
    ImportDiscoveredResources,
)
from app.use_cases.federation.peers.lookup import PeerLookup
from app.use_cases.federation.ports.collection import PeerCollector, PeerStore
from app.use_cases.federation.shared.results import PeerCollectionFailure
from app.use_cases.shared.ports.background import PeerCollectionSessions
from app.use_cases.shared.queries.filters import PeerQuery


class CollectPeer:
    def __init__(
        self,
        *,
        federation_availability: FederationAvailability,
        import_discovered_resources: ImportDiscoveredResources,
        peer_external_repository: PeerCollector,
        peer_lookup: PeerLookup,
        peer_repository: PeerStore,
    ) -> None:
        self.federation_availability = federation_availability
        self.import_discovered_resources = import_discovered_resources
        self.peer_external_repository = peer_external_repository
        self.peer_lookup = peer_lookup
        self.peer_repository = peer_repository

    async def execute(self, uuid: uuid_pkg.UUID) -> Peer:
        self.federation_availability.is_federation_enable()
        peer = self.peer_lookup.get_peer(uuid)
        self.federation_availability.is_collection_available(peer)
        peer.begin_collection(datetime.now(UTC))
        peer = self.peer_repository.update(peer.uuid, peer)
        try:
            collected = await self.peer_external_repository.collect(peer.url)
        except PeerCollectionFailure as error:
            peer.record_collection_failure(error.status, str(error))
            return self.peer_repository.update(peer.uuid, peer)
        peer.record_collection(
            collected.state, collected.last_ping, datetime.now(UTC)
        )
        peer = self.peer_repository.update(peer.uuid, peer)
        self.import_discovered_resources.insert_discovered_urls(collected.urls)
        self.import_discovered_resources.insert_discovered_repos(
            collected.repos
        )
        return peer


class CollectFederation:
    COLLECT_ALL_MAX_DELAY = 60 * 60 - 1

    SCAN_ALL_MAX_DELAY = 10 * 60 - 1

    def __init__(
        self,
        *,
        collection_sessions: PeerCollectionSessions,
        federation_availability: FederationAvailability,
        peer_repository: PeerStore,
    ) -> None:
        self.collection_sessions = collection_sessions
        self.federation_availability = federation_availability
        self.peer_repository = peer_repository

    async def execute(self, max_delay: int) -> str:
        self.federation_availability.is_federation_enable()
        _, peers = self.peer_repository.list(
            PeerQuery(trust_status=[PeerTrustStatus.TRUST.value])
        )
        peer_uuids = [peer.uuid for peer in peers]
        collected = await asyncio.gather(
            *(self.collect_with_delay(uuid, max_delay) for uuid in peer_uuids),
            return_exceptions=True,
        )
        failed = 0
        for uuid, result in zip(peer_uuids, collected, strict=True):
            if isinstance(result, asyncio.CancelledError):
                raise result
            if isinstance(result, Exception):
                logging.error(
                    "Failed to collect peer %s", uuid, exc_info=result
                )
                failed += 1
            elif (
                result.last_collection_status
                != PeerCollectionStatus.SUCCESS.value
            ):
                failed += 1
        return f"Scanned {len(collected)}, failed {failed}"

    async def collect_with_delay(
        self, uuid: uuid_pkg.UUID, max_delay: int
    ) -> Peer:
        await asyncio.sleep(random.randint(0, max_delay))
        return await self.collection_sessions.collect(uuid)
