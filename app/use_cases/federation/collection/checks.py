from app.entities.federation.enums import PeerCollectionStatus, PeerTrustStatus
from app.entities.federation.peer import Peer
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import FeatureFlagError, PeerError
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class FederationAvailability:
    def __init__(self, *, runtime: InstanceConfiguration) -> None:
        self.runtime = runtime

    def is_federation_enable(self) -> None:
        if not self.runtime.get().pu_ff_federation_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)

    @staticmethod
    def is_collection_available(peer: Peer) -> None:
        if peer.trust_status != PeerTrustStatus.TRUST.value:
            msg = f"Collection is not available, Peer trust status is {peer.trust_status}, but it should have been {PeerTrustStatus.TRUST.value}"
            raise PeerError(msg, code=ErrorCode.PEER_COLLECTION_TRUST)

    @staticmethod
    def is_valid_collection_status(peer: Peer) -> None:
        if peer.last_collection_status != PeerCollectionStatus.SUCCESS.value:
            msg = (
                peer.last_collection_error
                or f"Collection {peer.url} is failed"
            )
            raise PeerError(msg, code=ErrorCode.PEER_COLLECTION_FAILED)
