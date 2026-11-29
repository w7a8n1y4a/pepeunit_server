import uuid as uuid_pkg

from fastapi import APIRouter, Depends, status

from app.interface_adapters.inbound.http.dependencies import (
    HttpUseCase,
    instance_configuration,
)
from app.interface_adapters.inbound.http.schemas.federation.peer import (
    PeerCreate,
    PeerFilter,
    PeerRead,
    PeerReposPage,
    PeersPage,
    PeerUpdate,
    PeerUrlsPage,
)
from app.use_cases.federation.collection.scan import (
    ScheduleFederationScan,
    SchedulePeerScan,
)
from app.use_cases.federation.peers.management import (
    ChangePeerTrust,
    RegisterPeer,
    RemovePeer,
)
from app.use_cases.federation.peers.public import (
    ListPeerAddresses,
    ListPublishedPeers,
    ListPublishedRepositories,
)
from app.use_cases.federation.shared.results import PeerAddresses, VisiblePeers
from app.use_cases.shared.ports.configuration import InstanceConfiguration

router = APIRouter()


@router.get("", response_model=PeersPage)
def get_peers(
    filters: PeerFilter = Depends(PeerFilter),
    list_published_peers: ListPublishedPeers = Depends(
        HttpUseCase(ListPublishedPeers)
    ),
    configuration: InstanceConfiguration = Depends(instance_configuration),
) -> VisiblePeers:
    return list_published_peers.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )


@router.get("/urls", response_model=PeerUrlsPage)
def get_peer_urls(
    filters: PeerFilter = Depends(PeerFilter),
    list_peer_addresses: ListPeerAddresses = Depends(
        HttpUseCase(ListPeerAddresses)
    ),
    configuration: InstanceConfiguration = Depends(instance_configuration),
) -> PeerAddresses:
    return list_peer_addresses.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )


@router.get("/repos", response_model=PeerReposPage)
def get_peer_repos(
    filters: PeerFilter = Depends(PeerFilter),
    list_published_repositories: ListPublishedRepositories = Depends(
        HttpUseCase(ListPublishedRepositories)
    ),
    configuration: InstanceConfiguration = Depends(instance_configuration),
):
    return list_published_repositories.execute(
        filters.to_query(configuration.get().pu_instance_max_pagination_size)
    )


@router.post("", response_model=PeerRead, status_code=status.HTTP_201_CREATED)
def create_peer(
    data: PeerCreate,
    register_peer: RegisterPeer = Depends(HttpUseCase(RegisterPeer)),
):
    return register_peer.execute(data.url)


@router.post("/scan_all", status_code=status.HTTP_204_NO_CONTENT)
def scan_peers(
    schedule_federation_scan: ScheduleFederationScan = Depends(
        HttpUseCase(ScheduleFederationScan)
    ),
):
    schedule_federation_scan.execute()


@router.post("/scan/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def scan_peer(
    uuid: uuid_pkg.UUID,
    schedule_peer_scan: SchedulePeerScan = Depends(
        HttpUseCase(SchedulePeerScan)
    ),
):
    schedule_peer_scan.execute(uuid)


@router.patch("/{uuid}", response_model=PeerRead)
def update_peer(
    uuid: uuid_pkg.UUID,
    data: PeerUpdate,
    change_peer_trust: ChangePeerTrust = Depends(HttpUseCase(ChangePeerTrust)),
):
    return change_peer_trust.execute(uuid, data.trust_status)


@router.delete("/{uuid}", status_code=status.HTTP_204_NO_CONTENT)
def delete_peer(
    uuid: uuid_pkg.UUID,
    remove_peer: RemovePeer = Depends(HttpUseCase(RemovePeer)),
):
    remove_peer.execute(uuid)
