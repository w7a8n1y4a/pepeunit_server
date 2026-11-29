import uuid as uuid_pkg
from datetime import datetime

from pydantic import BaseModel

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.shared.enums import VisibilityLevel


class MqttRead(BaseModel):
    result: str


class UnitIORead(BaseModel):
    uuid: uuid_pkg.UUID

    type: UnitIOTypeEnum
    visibility_level: VisibilityLevel

    is_rewritable_input: bool

    max_connections: int

    topic_name: str
    last_update_datetime: datetime

    is_data_pipe_active: bool
    data_pipe_yml: str | None = None
    data_pipe_status: str | None = None
    data_pipe_error: str | None = None

    create_datetime: datetime
    state: str | None = None
    last_message_error: str | None = None

    unit_uuid: uuid_pkg.UUID
    creator_uuid: uuid_pkg.UUID


class UnitIOsResult(BaseModel):
    count: int
    unit_ios: list[UnitIORead]
