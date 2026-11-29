from sqlmodel import Session, col, select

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
        query = select(PeerRow)

        fields = {"trust_status": PeerRow.trust_status}
        query = apply_enums(query, filters, fields)

        query = query.order_by(
            col(PeerRow.last_success_datetime).desc().nullslast(),
            col(PeerRow.url).asc(),
        )

        count, query = apply_offset_and_limit(self.db, query, filters)
        return count, [self.to_entity(row) for row in self.db.exec(query)]

    def list_urls(self, filters: PageRequest) -> tuple[int, list[str]]:
        query = select(PeerRow.url).order_by(
            col(PeerRow.url).collate("C").asc()
        )
        count, query = apply_offset_and_limit(self.db, query, filters)
        return count, list(self.db.exec(query))

    def is_unique_url(self, url: str) -> None:
        query = select(PeerRow.uuid).where(PeerRow.url == url).limit(1)

        if self.db.exec(query).first() is not None:
            msg = f'Url "{url}" is exist'
            raise PeerError(msg, code=ErrorCode.PEER_URL_EXISTS)
