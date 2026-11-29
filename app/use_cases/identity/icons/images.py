import uuid as uuid_pkg

from app.entities.identity.enums import IconEntityType
from app.entities.identity.icon import Icon
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.identity.icons.target import IconOwnership
from app.use_cases.identity.ports.accounts import IconStore
from app.use_cases.shared.ports.images import IconImages
from app.use_cases.shared.validation.values import is_valid_object


class ReadIcon:
    def __init__(self, *, icon_repository: IconStore) -> None:
        self.icon_repository = icon_repository

    def execute(self, uuid: uuid_pkg.UUID) -> Icon:
        icon = self.icon_repository.get(uuid)
        is_valid_object(icon, NotFoundEntity.ICON)
        return icon


class UploadIcon:
    def __init__(
        self,
        *,
        icon_ownership: IconOwnership,
        icon_repository: IconStore,
        images: IconImages,
    ) -> None:
        self.icon_ownership = icon_ownership
        self.icon_repository = icon_repository
        self.images = images

    def execute(
        self,
        entity_uuid: uuid_pkg.UUID,
        entity_type: IconEntityType,
        image: bytes,
    ) -> Icon:
        self.images.validate(image)
        self.icon_ownership.entity(entity_uuid, entity_type)
        return self.icon_repository.replace(entity_uuid, entity_type, image)
