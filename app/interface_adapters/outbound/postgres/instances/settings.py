from sqlmodel import Session

from app.entities.instances.settings import InstanceSettings
from app.interface_adapters.outbound.postgres.rows.instances.settings import (
    InstanceSettingsRow,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)


class InstanceSettingsRepository(
    BaseRepository[InstanceSettings, InstanceSettingsRow]
):
    def __init__(self, db: Session) -> None:
        super().__init__(InstanceSettingsRow, InstanceSettings, db)
