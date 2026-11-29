import uuid as uuid_pkg
from dataclasses import dataclass, field
from datetime import datetime

from app.entities.federation.enums import PeerCollectionStatus, PeerTrustStatus
from app.entities.shared.json_value import JsonValue


@dataclass(kw_only=True, eq=False)
class Peer:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    url: str
    trust_status: PeerTrustStatus = PeerTrustStatus.PENDING
    last_ping: float | None = None
    last_collection_status: PeerCollectionStatus | None = None
    last_success_datetime: datetime | None = None
    last_attempt_datetime: datetime | None = None
    consecutive_success_count: int = 0
    last_collection_error: str | None = None
    state: dict[str, JsonValue] | None = None
    create_datetime: datetime

    MAX_COLLECTION_ERROR_LENGTH = 256

    def change_trust(self, status: PeerTrustStatus) -> None:
        self.trust_status = status
        if status == PeerTrustStatus.BLOCKING:
            self.last_collection_status = PeerCollectionStatus.BLOCKING
            self.last_ping = None
            self.last_collection_error = None

    def begin_collection(self, at: datetime) -> None:
        self.last_attempt_datetime = at
        self.last_collection_error = None

    def record_collection(
        self, state: dict[str, JsonValue], ping: float, at: datetime
    ) -> None:
        self.state = state
        self.last_ping = ping
        self.last_collection_status = PeerCollectionStatus.SUCCESS
        self.last_success_datetime = at
        self.consecutive_success_count += 1
        self.last_collection_error = None

    def record_collection_failure(
        self, status: PeerCollectionStatus, message: str
    ) -> None:
        self.last_collection_status = status
        self.last_ping = None
        self.consecutive_success_count = 0
        self.last_collection_error = message[
            : self.MAX_COLLECTION_ERROR_LENGTH
        ]
