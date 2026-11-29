import uuid as uuid_pkg
from dataclasses import dataclass, field
from datetime import datetime

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.shared.enums import VisibilityLevel
from app.entities.telemetry.data_pipe_contract import DataPipeStatus


@dataclass(kw_only=True, eq=False)
class UnitIO:
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    type: UnitIOTypeEnum
    visibility_level: VisibilityLevel = VisibilityLevel.PUBLIC
    is_rewritable_input: bool = False
    max_connections: int = 10
    topic_name: str
    create_datetime: datetime
    state: str | None = None
    last_message_error: str | None = None
    last_update_datetime: datetime
    is_data_pipe_active: bool = False
    data_pipe_yml: str | None = None
    data_pipe_status: DataPipeStatus | None = DataPipeStatus.INACTIVE
    data_pipe_error: str | None = None
    creator_uuid: uuid_pkg.UUID | None = None
    unit_uuid: uuid_pkg.UUID | None = None

    @property
    def key(self) -> tuple[UnitIOTypeEnum, str]:
        return self.type, self.topic_name

    def apply_visibility_floor(
        self, parent_visibility: VisibilityLevel, at: datetime
    ) -> bool:
        if (
            VisibilityLevel(parent_visibility).rank
            <= VisibilityLevel(self.visibility_level).rank
        ):
            return False
        self.visibility_level = parent_visibility
        self.last_update_datetime = at
        return True

    @staticmethod
    def topic_for(domain: str, uuid: uuid_pkg.UUID) -> str:
        return f"{domain}/{uuid}"
