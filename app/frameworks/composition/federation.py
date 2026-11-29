from collections.abc import Callable

from app.frameworks.background.jobs import BackgroundPeerCollection
from app.frameworks.settings.environment import runtime, settings
from app.use_cases.federation.collection.checks import FederationAvailability
from app.use_cases.federation.collection.discovery import (
    ImportDiscoveredResources,
)
from app.use_cases.federation.collection.retention import RemoveStalePeers
from app.use_cases.federation.collection.scan import (
    RunPeerScan,
    ScheduleFederationScan,
    SchedulePeerScan,
)
from app.use_cases.federation.collection.worker import (
    CollectFederation,
    CollectPeer,
)
from app.use_cases.federation.peers.lookup import PeerLookup
from app.use_cases.federation.peers.management import (
    ChangePeerTrust,
    ListPeers,
    ReadPeer,
    RegisterPeer,
    RemovePeer,
)
from app.use_cases.federation.peers.public import (
    ListPeerAddresses,
    ListPublishedPeers,
    ListPublishedRepositories,
)
from app.use_cases.federation.peers.validation import PeerAddressesPolicy
from app.use_cases.instances.publication.snapshot import PublishInstance
from app.use_cases.operations.tasks.scheduling import (
    EnforceOperationCooldown,
    StartOperation,
)
from app.use_cases.repositories.catalog.registration import (
    RegisterGitRepository,
)


class FederationComposition:
    def federation_factories(self) -> dict[type, Callable[[], object]]:
        return {
            RegisterPeer: self.make_register_peer,
            ReadPeer: self.make_read_peer,
            ListPeers: self.make_list_peers,
            ChangePeerTrust: self.make_change_peer_trust,
            RemovePeer: self.make_remove_peer,
            ListPublishedPeers: self.make_list_published_peers,
            ListPeerAddresses: self.make_list_peer_addresses,
            ListPublishedRepositories: self.make_list_published_repositories,
            PeerLookup: self.make_peer_lookup,
            PeerAddressesPolicy: self.make_peer_addresses_policy,
            SchedulePeerScan: self.make_schedule_peer_scan,
            ScheduleFederationScan: self.make_schedule_federation_scan,
            RunPeerScan: self.make_run_peer_scan,
            CollectPeer: self.make_collect_peer,
            CollectFederation: self.make_collect_federation,
            ImportDiscoveredResources: self.make_import_discovered_resources,
            RemoveStalePeers: self.make_remove_stale_peers,
            FederationAvailability: self.make_federation_availability,
        }

    def make_register_peer(self) -> RegisterPeer:
        return RegisterPeer(
            identity=self.identity,
            peer_addresses_policy=self.resolve(PeerAddressesPolicy),
            peer_repository=self.peer_repository,
        )

    def make_read_peer(self) -> ReadPeer:
        return ReadPeer(
            identity=self.identity, peer_lookup=self.resolve(PeerLookup)
        )

    def make_list_peers(self) -> ListPeers:
        return ListPeers(
            identity=self.identity, peer_repository=self.peer_repository
        )

    def make_change_peer_trust(self) -> ChangePeerTrust:
        return ChangePeerTrust(
            identity=self.identity,
            peer_addresses_policy=self.resolve(PeerAddressesPolicy),
            peer_lookup=self.resolve(PeerLookup),
            peer_repository=self.peer_repository,
        )

    def make_remove_peer(self) -> RemovePeer:
        return RemovePeer(
            identity=self.identity,
            peer_lookup=self.resolve(PeerLookup),
            peer_repository=self.peer_repository,
        )

    def make_list_published_peers(self) -> ListPublishedPeers:
        return ListPublishedPeers(peer_repository=self.peer_repository)

    def make_list_peer_addresses(self) -> ListPeerAddresses:
        return ListPeerAddresses(peer_repository=self.peer_repository)

    def make_list_published_repositories(self) -> ListPublishedRepositories:
        return ListPublishedRepositories(
            instance_cache_repository=self.processes.federation
        )

    def make_peer_lookup(self) -> PeerLookup:
        return PeerLookup(peer_repository=self.peer_repository)

    def make_peer_addresses_policy(self) -> PeerAddressesPolicy:
        return PeerAddressesPolicy()

    def make_schedule_peer_scan(self) -> SchedulePeerScan:
        return SchedulePeerScan(
            identity=self.identity,
            federation_availability=self.resolve(FederationAvailability),
            peer_lookup=self.resolve(PeerLookup),
            start_operation=self.resolve(StartOperation),
        )

    def make_schedule_federation_scan(self) -> ScheduleFederationScan:
        return ScheduleFederationScan(
            identity=self.identity,
            enforce_operation_cooldown=self.resolve(EnforceOperationCooldown),
            federation_availability=self.resolve(FederationAvailability),
            start_operation=self.resolve(StartOperation),
        )

    def make_run_peer_scan(self) -> RunPeerScan:
        return RunPeerScan(
            collect_peer=self.resolve(CollectPeer),
            federation_availability=self.resolve(FederationAvailability),
            peer_addresses_policy=self.resolve(PeerAddressesPolicy),
            publish_instance=self.resolve(PublishInstance),
        )

    def make_collect_peer(self) -> CollectPeer:
        return CollectPeer(
            federation_availability=self.resolve(FederationAvailability),
            import_discovered_resources=self.resolve(
                ImportDiscoveredResources
            ),
            peer_external_repository=self.peer_external_repository,
            peer_lookup=self.resolve(PeerLookup),
            peer_repository=self.peer_repository,
        )

    def make_collect_federation(self) -> CollectFederation:
        return CollectFederation(
            collection_sessions=BackgroundPeerCollection(self.composition),
            federation_availability=self.resolve(FederationAvailability),
            peer_repository=self.peer_repository,
        )

    def make_import_discovered_resources(self) -> ImportDiscoveredResources:
        return ImportDiscoveredResources(
            instance_url=settings.pu_current_instance_url,
            peer_addresses_policy=self.resolve(PeerAddressesPolicy),
            peer_repository=self.peer_repository,
            register_git_repository=self.resolve(RegisterGitRepository),
            repo_repository=self.repo_repository,
            rollback=self.db.rollback,
        )

    def make_remove_stale_peers(self) -> RemoveStalePeers:
        return RemoveStalePeers(
            collect_peer=self.resolve(CollectPeer),
            federation_availability=self.resolve(FederationAvailability),
            peer_lookup=self.resolve(PeerLookup),
            peer_repository=self.peer_repository,
            rollback=self.db.rollback,
            runtime=runtime,
        )

    def make_federation_availability(self) -> FederationAvailability:
        return FederationAvailability(runtime=runtime)
