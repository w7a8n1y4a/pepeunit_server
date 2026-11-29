from sqlmodel import Session, col

from app.entities.federation.peer import Peer
from app.entities.shared.error_codes import ErrorCode
from app.interface_adapters.outbound.postgres.rows.federation.peer import (
    PeerRow,
)
from app.interface_adapters.outbound.postgres.shared.queries import (
    apply_enums,
    apply_offset_and_limit,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)
from app.use_cases.shared.errors import PeerError
from app.use_cases.shared.queries.filters import PageRequest, PeerQuery


class PeerRepository(BaseRepository[Peer, PeerRow]):
    def __init__(self, db: Session) -> None:
        super().__init__(PeerRow, Peer, db)

    def list(self, filters: PeerQuery) -> tuple[int, list[Peer]]:
        query = self.db.query(PeerRow)

        fields = {"trust_status": PeerRow.trust_status}
        query = apply_enums(query, filters, fields)

        query = query.order_by(
            col(PeerRow.last_success_datetime).desc().nullslast(),
            col(PeerRow.url).asc(),
        )

        count, query = apply_offset_and_limit(query, filters)
        return count, [self.to_entity(row) for row in query.all()]

    def list_urls(self, filters: PageRequest) -> tuple[int, list[str]]:
        query = self.db.query(PeerRow.url).order_by(
            col(PeerRow.url).collate("C").asc()
        )
        count, query = apply_offset_and_limit(query, filters)
        return count, [url for (url,) in query.all()]

    def is_unique_url(self, url: str) -> None:
        peer = self.db.query(PeerRow).filter(PeerRow.url == url).first()

        if peer:
            msg = f'Url "{url}" is exist'
            raise PeerError(msg, code=ErrorCode.PEER_URL_EXISTS)
