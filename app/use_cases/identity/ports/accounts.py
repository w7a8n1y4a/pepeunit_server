import uuid as uuid_pkg
from typing import Protocol

from app.entities.devices.unit import Unit
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.enums import IconEntityType, PermissionEntities
from app.entities.identity.icon import Icon
from app.entities.identity.permission import Permission, PermissionGrant
from app.entities.identity.user import User
from app.use_cases.shared.queries.filters import PermissionQuery, UserQuery


class UserStore(Protocol):
    def create(self, obj: User) -> User: ...

    def delete(self, uuid: uuid_pkg.UUID) -> None: ...

    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> User | None: ...

    def get_all_count(self) -> int: ...

    def get_owner(self) -> User | None: ...

    def get_user_by_hash_public_key(
        self, hash_public_key: str
    ) -> User | None: ...

    def get_user_by_telegram_id(
        self, telegram_chat_id: str
    ) -> User | None: ...

    def is_valid_telegram_chat_id(
        self, telegram_chat_id: str, uuid: uuid_pkg.UUID | None = None
    ) -> None: ...

    def list(self, filters: UserQuery) -> tuple[int, list[User]]: ...

    def update(self, uuid: uuid_pkg.UUID, obj: User) -> User: ...


class PermissionStore(Protocol):
    def create(self, base_permission: PermissionGrant) -> PermissionGrant: ...

    def delete(self, uuid: uuid_pkg.UUID) -> None: ...

    def get_agent(
        self, base_permission: PermissionGrant
    ) -> User | Unit | None: ...

    def get_for_pair(
        self, agent_uuid: uuid_pkg.UUID, resource_uuid: uuid_pkg.UUID
    ) -> Permission | None: ...

    def get_resource(
        self, base_permission: PermissionGrant
    ) -> Unit | UnitIO | None: ...

    def get_resource_agents(
        self, filters: PermissionQuery
    ) -> tuple[int, list[PermissionGrant]]: ...

    def has_grant(
        self,
        agent_type: PermissionEntities,
        agent_uuid: uuid_pkg.UUID,
        resource_type: PermissionEntities,
        resource_uuid: uuid_pkg.UUID,
    ) -> bool: ...


class IconStore(Protocol):
    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> Icon | None: ...

    def replace(
        self, uuid: uuid_pkg.UUID, entity_type: IconEntityType, image: bytes
    ) -> Icon: ...

    def stage_image(self, image: bytes) -> Icon: ...
