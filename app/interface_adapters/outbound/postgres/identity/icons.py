import uuid as uuid_pkg
from datetime import UTC, datetime

from sqlmodel import Session

from app.entities.identity.enums import IconEntityType
from app.entities.identity.icon import Icon
from app.entities.shared.identifiers import NotFoundEntity
from app.interface_adapters.outbound.documents.images.icon import IconImage
from app.interface_adapters.outbound.postgres.rows.devices.group import (
    UnitGroupRow,
)
from app.interface_adapters.outbound.postgres.rows.devices.unit import UnitRow
from app.interface_adapters.outbound.postgres.rows.identity.icon import IconRow
from app.interface_adapters.outbound.postgres.rows.identity.user import UserRow
from app.interface_adapters.outbound.postgres.rows.instances.settings import (
    InstanceSettingsRow,
)
from app.interface_adapters.outbound.postgres.shared.repository import (
    BaseRepository,
)
from app.use_cases.shared.validation.values import is_valid_object


class IconRepository(BaseRepository[Icon, IconRow]):
    def __init__(self, db: Session) -> None:
        super().__init__(IconRow, Icon, db)

    def stage_image(self, image: bytes) -> Icon:
        icon = Icon(
            image_bin=image,
            create_datetime=datetime.now(UTC),
            size=len(image),
            image_hash=IconImage.md5(image),
        )
        super().stage(icon)
        return icon

    def replace(
        self, uuid: uuid_pkg.UUID, entity_type: IconEntityType, image: bytes
    ) -> Icon:
        model, entity = {
            IconEntityType.USER: (UserRow, NotFoundEntity.USER),
            IconEntityType.UNIT: (UnitRow, NotFoundEntity.UNIT),
            IconEntityType.UNIT_GROUP: (
                UnitGroupRow,
                NotFoundEntity.UNIT_GROUP,
            ),
            IconEntityType.INSTANCE: (
                InstanceSettingsRow,
                NotFoundEntity.INSTANCE_SETTINGS,
            ),
        }[entity_type]
        target = self.db.get(model, uuid, with_for_update=True)
        is_valid_object(target, entity)
        icon = self.stage_image(image)

        old_uuid = target.icon_uuid
        target.icon_uuid = icon.uuid
        self.db.flush()
        self.delete(old_uuid)
        return icon
