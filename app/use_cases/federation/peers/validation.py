from urllib.parse import urlparse, urlunparse

from app.entities.federation.enums import PeerTrustStatus
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import PeerError


class PeerAddressesPolicy:
    @staticmethod
    def peer_origin(url: str) -> str:
        parsed = urlparse(url)
        return f"{parsed.scheme}://{parsed.netloc}"

    @staticmethod
    def is_valid_url(url: str) -> str:
        parsed = urlparse(url.strip())
        if parsed.scheme not in ("http", "https"):
            msg = "Peer URL scheme must be http or https"
            raise PeerError(msg, code=ErrorCode.PEER_URL_SCHEME)
        if not parsed.hostname:
            msg = "Peer URL must include a host"
            raise PeerError(msg, code=ErrorCode.PEER_URL_HOST)
        if parsed.query or parsed.fragment:
            msg = "Peer URL must not include query or fragment"
            raise PeerError(msg, code=ErrorCode.PEER_URL_QUERY)
        if parsed.username or parsed.password:
            msg = "Peer URL must not include credentials"
            raise PeerError(msg, code=ErrorCode.PEER_URL_CREDENTIALS)
        path = parsed.path.rstrip("/")
        if not path.endswith("/instances/current"):
            msg = 'Peer URL must point to the "/instances/current" endpoint'
            raise PeerError(msg, code=ErrorCode.PEER_URL_ENDPOINT)
        netloc = parsed.hostname.lower()
        if parsed.port is not None:
            netloc = f"{netloc}:{parsed.port}"
        return urlunparse((parsed.scheme.lower(), netloc, path, "", "", ""))

    @staticmethod
    def is_valid_trust_status(trust_status: PeerTrustStatus) -> None:
        if trust_status not in (
            PeerTrustStatus.TRUST,
            PeerTrustStatus.BLOCKING,
        ):
            msg = f"Trust status can only be {PeerTrustStatus.TRUST.value} or {PeerTrustStatus.BLOCKING.value}"
            raise PeerError(msg, code=ErrorCode.PEER_TRUST_STATUS_INVALID)
