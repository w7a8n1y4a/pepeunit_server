import datetime as dt
import uuid as uuid_pkg

from app.entities.devices.groups.group import UnitGroup
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.groups.names import UnitGroupNames
from app.use_cases.devices.ports.unit_storage import UnitGroupStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.accounts import IconStore
from app.use_cases.shared.errors import UnitGroupError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.ports.images import IconImages
from app.use_cases.shared.queries.filters import UnitGroupQuery
from app.use_cases.shared.validation.values import is_valid_object


class CreateUnitGroup:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        icon_repository: IconStore,
        images: IconImages,
        runtime: InstanceConfiguration,
        unit_group_names: UnitGroupNames,
        unit_group_repository: UnitGroupStore,
    ) -> None:
        self.identity = identity
        self.icon_repository = icon_repository
        self.images = images
        self.runtime = runtime
        self.unit_group_names = unit_group_names
        self.unit_group_repository = unit_group_repository

    def execute(self, name: str) -> UnitGroup:
        self.identity.authorization.check_access([AgentType.USER])
        self.unit_group_names.validate_name(name)
        self.is_valid_group_count()
        group = UnitGroup(
            name=name,
            creator_uuid=self.identity.current_agent.uuid,
            create_datetime=dt.datetime.now(dt.UTC),
        )
        group.icon_uuid = self.icon_repository.stage_image(
            self.images.generate(str(group.uuid))
        ).uuid
        return self.unit_group_repository.create(group)

    def is_valid_group_count(self) -> None:
        limit = int(self.runtime.get().pu_instance_user_max_group)
        count = self.unit_group_repository.count_by_creator(
            self.identity.current_agent.uuid
        )
        if count >= limit:
            msg = f"Group count is {count}, the limit is {limit}"
            raise UnitGroupError(msg, code=ErrorCode.UNIT_GROUP_COUNT_LIMIT)


class ReadUnitGroup:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        unit_group_repository: UnitGroupStore,
    ) -> None:
        self.identity = identity
        self.unit_group_repository = unit_group_repository

    def execute(self, uuid: uuid_pkg.UUID) -> UnitGroup:
        self.identity.authorization.check_access([AgentType.USER])
        group = self.unit_group_repository.get(uuid)
        is_valid_object(group, NotFoundEntity.UNIT_GROUP)
        self.identity.authorization.check_ownership(
            group, [OwnershipType.CREATOR]
        )
        return group


class ChangeUnitGroup:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        unit_group_names: UnitGroupNames,
        unit_group_repository: UnitGroupStore,
    ) -> None:
        self.identity = identity
        self.unit_group_names = unit_group_names
        self.unit_group_repository = unit_group_repository

    def execute(self, uuid: uuid_pkg.UUID, name: str | None) -> UnitGroup:
        self.identity.authorization.check_access([AgentType.USER])
        group = self.unit_group_repository.get(uuid)
        is_valid_object(group, NotFoundEntity.UNIT_GROUP)
        self.identity.authorization.check_ownership(
            group, [OwnershipType.CREATOR]
        )
        if name:
            self.unit_group_names.validate_name(name)
        if name is not None:
            group.name = name
        return self.unit_group_repository.update(uuid, group)


class RemoveUnitGroup:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        unit_group_repository: UnitGroupStore,
    ) -> None:
        self.identity = identity
        self.unit_group_repository = unit_group_repository

    def execute(self, uuid: uuid_pkg.UUID) -> None:
        self.identity.authorization.check_access([AgentType.USER])
        group = self.unit_group_repository.get(uuid, for_update=True)
        is_valid_object(group, NotFoundEntity.UNIT_GROUP)
        self.identity.authorization.check_ownership(
            group, [OwnershipType.CREATOR]
        )
        self.unit_group_repository.delete(group.uuid)


class ListUnitGroups:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        unit_group_repository: UnitGroupStore,
    ) -> None:
        self.identity = identity
        self.unit_group_repository = unit_group_repository

    def execute(self, filters: UnitGroupQuery) -> tuple[int, list[UnitGroup]]:
        self.identity.authorization.check_access([AgentType.USER])
        return self.unit_group_repository.list(
            filters, creator_uuid=self.identity.current_agent.uuid
        )
