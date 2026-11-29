import uuid as uuid_pkg

from app.entities.identity.enums import AgentType, UserRole, UserStatus
from app.entities.identity.user import User
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.shared.validation.values import is_valid_object


class PromoteAdmin:
    def __init__(
        self, *, identity: RequestIdentity, user_repository: UserStore
    ) -> None:
        self.identity = identity
        self.user_repository = user_repository

    def execute(self, uuid: uuid_pkg.UUID) -> User:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.OWNER]
        )
        user = self.user_repository.get(uuid)
        is_valid_object(user, NotFoundEntity.USER)
        user.role = UserRole.ADMIN
        return self.user_repository.update(user.uuid, user)


class RevokeAdmin:
    def __init__(
        self, *, identity: RequestIdentity, user_repository: UserStore
    ) -> None:
        self.identity = identity
        self.user_repository = user_repository

    def execute(self, uuid: uuid_pkg.UUID) -> User:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.OWNER]
        )
        user = self.user_repository.get(uuid)
        is_valid_object(user, NotFoundEntity.USER)
        user.role = UserRole.USER
        return self.user_repository.update(user.uuid, user)


class BlockUser:
    def __init__(
        self, *, identity: RequestIdentity, user_repository: UserStore
    ) -> None:
        self.identity = identity
        self.user_repository = user_repository

    def execute(self, uuid: uuid_pkg.UUID) -> User:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.ADMIN]
        )
        user = self.user_repository.get(uuid)
        is_valid_object(user, NotFoundEntity.USER)
        user.status = UserStatus.BLOCKED
        return self.user_repository.update(user.uuid, user)


class UnblockUser:
    def __init__(
        self, *, identity: RequestIdentity, user_repository: UserStore
    ) -> None:
        self.identity = identity
        self.user_repository = user_repository

    def execute(self, uuid: uuid_pkg.UUID) -> User:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.ADMIN]
        )
        user = self.user_repository.get(uuid)
        is_valid_object(user, NotFoundEntity.USER)
        user.status = UserStatus.ACTIVE
        return self.user_repository.update(user.uuid, user)
