import uuid as uuid_pkg
from datetime import timedelta

from app.entities.identity.enums import AgentType, UserRole
from app.entities.operations.enums import OperationTaskType
from app.entities.operations.task import OperationTask
from app.use_cases.federation.collection.checks import FederationAvailability
from app.use_cases.federation.collection.worker import CollectPeer
from app.use_cases.federation.peers.lookup import PeerLookup
from app.use_cases.federation.peers.validation import PeerAddressesPolicy
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.instances.publication.snapshot import PublishInstance
from app.use_cases.operations.shared.job import BackgroundJob
from app.use_cases.operations.tasks.scheduling import (
    EnforceOperationCooldown,
    StartOperation,
)


class SchedulePeerScan:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        federation_availability: FederationAvailability,
        peer_lookup: PeerLookup,
        start_operation: StartOperation,
    ) -> None:
        self.identity = identity
        self.federation_availability = federation_availability
        self.peer_lookup = peer_lookup
        self.start_operation = start_operation

    def execute(self, uuid: uuid_pkg.UUID) -> OperationTask:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.ADMIN]
        )
        self.federation_availability.is_federation_enable()
        self.peer_lookup.get_peer(uuid)
        return self.start_operation.execute(
            BackgroundJob(
                operation=OperationTaskType.SCAN_PEER, subject_uuid=uuid
            )
        )


class ScheduleFederationScan:
    SCAN_ALL_COOLDOWN = timedelta(minutes=10)

    def __init__(
        self,
        *,
        identity: RequestIdentity,
        enforce_operation_cooldown: EnforceOperationCooldown,
        federation_availability: FederationAvailability,
        start_operation: StartOperation,
    ) -> None:
        self.identity = identity
        self.enforce_operation_cooldown = enforce_operation_cooldown
        self.federation_availability = federation_availability
        self.start_operation = start_operation

    def execute(self) -> OperationTask:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.ADMIN]
        )
        self.federation_availability.is_federation_enable()
        self.enforce_operation_cooldown.execute(
            OperationTaskType.SCAN_ALL_PEERS, self.SCAN_ALL_COOLDOWN
        )
        return self.start_operation.execute(
            BackgroundJob(operation=OperationTaskType.SCAN_ALL_PEERS)
        )


class RunPeerScan:
    def __init__(
        self,
        *,
        collect_peer: CollectPeer,
        federation_availability: FederationAvailability,
        peer_addresses_policy: PeerAddressesPolicy,
        publish_instance: PublishInstance,
    ) -> None:
        self.collect_peer = collect_peer
        self.federation_availability = federation_availability
        self.peer_addresses_policy = peer_addresses_policy
        self.publish_instance = publish_instance

    async def execute(self, uuid: uuid_pkg.UUID) -> str:
        peer = await self.collect_peer.execute(uuid)
        self.publish_instance.execute()
        self.federation_availability.is_valid_collection_status(peer)
        origin = self.peer_addresses_policy.peer_origin(peer.url)
        return f"Scanned {origin}, ping {round(peer.last_ping)} ms"
