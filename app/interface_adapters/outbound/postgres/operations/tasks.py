from sqlmodel import Session, col, select

from app.entities.operations.enums import OperationTaskType
from app.entities.operations.task import OperationTask
from app.entities.shared.identifiers import UuidEntity
from app.interface_adapters.outbound.postgres.rows.operations.operation import (
    OperationTaskRow,
)
from app.interface_adapters.outbound.postgres.shared.queries import (
    apply_enums,
    apply_offset_and_limit,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)
from app.use_cases.shared.queries.filters import OperationTaskQuery
from app.use_cases.shared.validation.values import is_valid_uuid


class OperationTaskRepository(BaseRepository[OperationTask, OperationTaskRow]):
    def __init__(self, db: Session) -> None:
        super().__init__(OperationTaskRow, OperationTask, db)

    def list(
        self, filters: OperationTaskQuery
    ) -> tuple[int, list[OperationTask]]:
        query = select(OperationTaskRow)

        if filters.creator_uuid:
            query = query.where(
                OperationTaskRow.creator_uuid
                == is_valid_uuid(filters.creator_uuid, UuidEntity.USER)
            )

        fields = {
            "status": OperationTaskRow.status,
            "task_type": OperationTaskRow.task_type,
        }
        query = apply_enums(query, filters, fields)

        query = query.order_by(
            col(OperationTaskRow.start_datetime).desc().nullslast(),
            col(OperationTaskRow.create_datetime).desc(),
        )

        count, query = apply_offset_and_limit(self.db, query, filters)
        return count, [self.to_entity(row) for row in self.db.exec(query)]

    def get_latest_by_type(
        self, task_type: OperationTaskType
    ) -> OperationTask | None:
        count, tasks = self.list(
            OperationTaskQuery(task_type=[task_type.value], limit=1)
        )
        return tasks[0] if tasks else None
