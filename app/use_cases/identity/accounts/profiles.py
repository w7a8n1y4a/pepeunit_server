import uuid as uuid_pkg

from app.entities.identity.enums import AgentType
from app.entities.identity.user import User
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.entities.shared.name import NamePolicy
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.shared.errors import UserError
from app.use_cases.shared.queries.filters import UserQuery
from app.use_cases.shared.validation.values import is_valid_object


class ReadUser:
    def __init__(
        self, *, identity: RequestIdentity, user_repository: UserStore
    ) -> None:
        self.identity = identity
        self.user_repository = user_repository

    def execute(self, uuid: uuid_pkg.UUID) -> User:
        self.identity.authorization.check_access(
            [AgentType.USER, AgentType.GRAFANA]
        )
        user = self.user_repository.get(uuid)
        is_valid_object(user, NotFoundEntity.USER)
        return user


class ListUsers:
    def __init__(
        self, *, identity: RequestIdentity, user_repository: UserStore
    ) -> None:
        self.identity = identity
        self.user_repository = user_repository

    def execute(self, filters: UserQuery) -> tuple[int, list[User]]:
        self.identity.authorization.check_access([AgentType.USER])
        return self.user_repository.list(filters)


class ChangeUserLogin:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        name_policy: NamePolicy,
        user_repository: UserStore,
    ) -> None:
        self.identity = identity
        self.name_policy = name_policy
        self.user_repository = user_repository

    def execute(self, login: str | None) -> User:
        self.identity.authorization.check_access([AgentType.USER])
        user = self.user_repository.get(self.identity.current_agent.uuid)
        is_valid_object(user, NotFoundEntity.USER)
        if not login:
            return user
        if not self.name_policy.allows(login):
            msg = "Login is not correct"
            raise UserError(msg, code=ErrorCode.USER_LOGIN_INVALID)
        user.login = login
        return self.user_repository.update(user.uuid, user)
