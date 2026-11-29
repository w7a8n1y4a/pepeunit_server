import uuid as uuid_pkg

from app.entities.devices.groups.group import UnitGroup
from app.entities.devices.unit import Unit
from app.entities.identity.enums import (
    AgentType,
    IconEntityType,
    OwnershipType,
    UserRole,
)
from app.entities.identity.user import User
from app.entities.instances.settings import InstanceSettings
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.ports.unit_storage import UnitGroupStore, UnitStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.operations.ports.instance import InstanceSettingsStore
from app.use_cases.shared.errors import NoAccessError, ValidationError
from app.use_cases.shared.validation.values import is_valid_object


class IconOwnership:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        instance_settings_repository: InstanceSettingsStore,
        unit_group_repository: UnitGroupStore,
        unit_repository: UnitStore,
        user_repository: UserStore,
    ) -> None:
        self.identity = identity
        self.instance_settings_repository = instance_settings_repository
        self.unit_group_repository = unit_group_repository
        self.unit_repository = unit_repository
        self.user_repository = user_repository

    def entity(self, entity_uuid: uuid_pkg.UUID, entity_type: IconEntityType):
        match entity_type:
            case IconEntityType.USER:
                return self.user(entity_uuid)
            case IconEntityType.UNIT:
                return self.unit(entity_uuid)
            case IconEntityType.UNIT_GROUP:
                return self.unit_group(entity_uuid)
            case IconEntityType.INSTANCE:
                return self.instance(entity_uuid)
            case _:
                msg = "Image target is not supported"
                raise ValidationError(
                    msg, code=ErrorCode.ICON_TARGET_UNSUPPORTED
                )

    def user(self, entity_uuid: uuid_pkg.UUID) -> User:
        self.identity.authorization.check_access([AgentType.USER])
        if self.identity.current_agent.uuid != entity_uuid:
            msg = "Only the user can change this icon"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_ICON_OWNER_ONLY)
        user = self.user_repository.get(entity_uuid)
        is_valid_object(user, NotFoundEntity.USER)
        return user

    def unit(self, entity_uuid: uuid_pkg.UUID) -> Unit:
        self.identity.authorization.check_access([AgentType.USER])
        unit = self.unit_repository.get(entity_uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_ownership(
            unit, [OwnershipType.CREATOR]
        )
        return unit

    def unit_group(self, entity_uuid: uuid_pkg.UUID) -> UnitGroup:
        self.identity.authorization.check_access([AgentType.USER])
        group = self.unit_group_repository.get(entity_uuid)
        is_valid_object(group, NotFoundEntity.UNIT_GROUP)
        self.identity.authorization.check_ownership(
            group, [OwnershipType.CREATOR]
        )
        return group

    def instance(self, entity_uuid: uuid_pkg.UUID) -> InstanceSettings:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.OWNER]
        )
        if entity_uuid != InstanceSettings.ROW_UUID:
            is_valid_object(None, NotFoundEntity.INSTANCE_SETTINGS)
        row = self.instance_settings_repository.get(InstanceSettings.ROW_UUID)
        is_valid_object(row, NotFoundEntity.INSTANCE_SETTINGS)
        return row
