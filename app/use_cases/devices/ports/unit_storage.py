import uuid as uuid_pkg
from typing import Protocol

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.devices.groups.group import UnitGroup
from app.entities.devices.groups.membership import UnitGroupUnit
from app.entities.devices.link import Link
from app.entities.devices.unit import Unit
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.agent import Agent
from app.use_cases.shared.queries.filters import (
    UnitGroupMemberQuery,
    UnitGroupQuery,
    UnitIOQuery,
    UnitQuery,
)


class UnitStore(Protocol):
    def delete(self, uuid: uuid_pkg.UUID) -> None: ...

    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> Unit | None: ...

    def get_all_count(self) -> int: ...

    def get_public_count(self) -> int: ...

    def list(
        self,
        filters: UnitQuery,
        viewer: Agent | None = None,
        is_include_output_unit_ios: bool = False,
    ) -> tuple[int, list[tuple[Unit, list[UnitIO]]]]: ...

    def list_for_group(
        self,
        group_uuid: uuid_pkg.UUID,
        filters: UnitGroupMemberQuery,
        viewer: Agent,
    ) -> tuple[int, list[Unit]]: ...

    def stage(self, entity: Unit) -> None: ...

    def stage_changes(self, entity: Unit) -> None: ...

    def update(self, uuid: uuid_pkg.UUID, obj: Unit) -> Unit: ...


class UnitIOStore(Protocol):
    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> UnitIO | None: ...

    def get_all_count(self) -> int: ...

    def get_by_topic(
        self,
        unit_uuid: uuid_pkg.UUID,
        direction: UnitIOTypeEnum,
        topic_name: str,
    ) -> UnitIO | None: ...

    def get_public_count(self) -> int: ...

    def get_topic_uuids(
        self, unit_uuid: uuid_pkg.UUID
    ) -> dict[tuple[str, str], uuid_pkg.UUID]: ...

    def list(
        self, filters: UnitIOQuery, viewer: Agent | None = None
    ) -> tuple[int, list[UnitIO]]: ...

    def list_for_unit(self, unit_uuid: uuid_pkg.UUID) -> list[UnitIO]: ...

    def stage_sync(
        self,
        created: list[UnitIO],
        updated: list[UnitIO],
        deleted: list[uuid_pkg.UUID],
    ) -> None: ...

    def update(self, uuid: uuid_pkg.UUID, obj: UnitIO) -> UnitIO: ...


class LinkStore(Protocol):
    def check(self, link: Link) -> bool: ...

    def count_by_input_node(self, input_uuid: uuid_pkg.UUID) -> int: ...

    def count_by_output_node(self, output_uuid: uuid_pkg.UUID) -> int: ...

    def create(self, obj: Link) -> Link: ...

    def delete(self, uuid: uuid_pkg.UUID) -> None: ...

    def get_all_count(self) -> int: ...

    def get_by_nodes(self, unit_ios: list[UnitIO]) -> list[Link]: ...

    def get_by_two_uuid(
        self, input_uuid: uuid_pkg.UUID, output_uuid: uuid_pkg.UUID
    ) -> Link | None: ...

    def get_public_count(self) -> int: ...


class UnitGroupStore(Protocol):
    def count_by_creator(self, creator_uuid: uuid_pkg.UUID) -> int: ...

    def create(self, obj: UnitGroup) -> UnitGroup: ...

    def delete(self, uuid: uuid_pkg.UUID) -> None: ...

    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> UnitGroup | None: ...

    def list(
        self, filters: UnitGroupQuery, creator_uuid: uuid_pkg.UUID
    ) -> tuple[int, list[UnitGroup]]: ...

    def update(self, uuid: uuid_pkg.UUID, obj: UnitGroup) -> UnitGroup: ...


class UnitGroupMemberships(Protocol):
    def create(self, obj: UnitGroupUnit) -> UnitGroupUnit: ...

    def delete(self, uuid: uuid_pkg.UUID) -> None: ...

    def get_link(
        self, unit_group_uuid: uuid_pkg.UUID, unit_uuid: uuid_pkg.UUID
    ) -> UnitGroupUnit | None: ...
