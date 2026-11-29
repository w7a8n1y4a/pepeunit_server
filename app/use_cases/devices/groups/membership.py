import uuid as uuid_pkg

from app.entities.devices.groups.membership import UnitGroupUnit
from app.entities.devices.unit import Unit
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.ports.unit_storage import (
    UnitGroupMemberships,
    UnitGroupStore,
    UnitStore,
)
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import UnitGroupError
from app.use_cases.shared.queries.filters import UnitGroupMemberQuery
from app.use_cases.shared.validation.values import is_valid_object


class ListGroupUnits:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        unit_group_repository: UnitGroupStore,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.unit_group_repository = unit_group_repository
        self.unit_repository = unit_repository

    def execute(
        self, uuid: uuid_pkg.UUID, filters: UnitGroupMemberQuery
    ) -> tuple[int, list[Unit]]:
        self.identity.authorization.check_access([AgentType.USER])
        group = self.unit_group_repository.get(uuid)
        is_valid_object(group, NotFoundEntity.UNIT_GROUP)
        self.identity.authorization.check_ownership(
            group, [OwnershipType.CREATOR]
        )
        return self.unit_repository.list_for_group(
            group.uuid, filters, self.identity.current_agent
        )


class AddGroupUnit:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        unit_group_repository: UnitGroupStore,
        unit_group_unit_repository: UnitGroupMemberships,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.unit_group_repository = unit_group_repository
        self.unit_group_unit_repository = unit_group_unit_repository
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID, unit_uuid: uuid_pkg.UUID) -> None:
        self.identity.authorization.check_access([AgentType.USER])
        group = self.unit_group_repository.get(uuid)
        is_valid_object(group, NotFoundEntity.UNIT_GROUP)
        self.identity.authorization.check_ownership(
            group, [OwnershipType.CREATOR]
        )
        unit = self.unit_repository.get(unit_uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_visibility(unit)
        if self.unit_group_unit_repository.get_link(group.uuid, unit.uuid):
            msg = "Unit is already in this group"
            raise UnitGroupError(
                msg, code=ErrorCode.UNIT_GROUP_UNIT_ALREADY_IN_GROUP
            )
        self.unit_group_unit_repository.create(
            UnitGroupUnit(unit_group_uuid=group.uuid, unit_uuid=unit.uuid)
        )


class RemoveGroupUnit:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        unit_group_repository: UnitGroupStore,
        unit_group_unit_repository: UnitGroupMemberships,
    ) -> None:
        self.identity = identity
        self.unit_group_repository = unit_group_repository
        self.unit_group_unit_repository = unit_group_unit_repository

    def execute(self, uuid: uuid_pkg.UUID, unit_uuid: uuid_pkg.UUID) -> None:
        self.identity.authorization.check_access([AgentType.USER])
        group = self.unit_group_repository.get(uuid)
        is_valid_object(group, NotFoundEntity.UNIT_GROUP)
        self.identity.authorization.check_ownership(
            group, [OwnershipType.CREATOR]
        )
        link = self.unit_group_unit_repository.get_link(group.uuid, unit_uuid)
        is_valid_object(link, NotFoundEntity.UNIT_GROUP_UNIT)
        self.unit_group_unit_repository.delete(link.uuid)
