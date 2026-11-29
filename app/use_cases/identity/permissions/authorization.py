from collections.abc import Sequence

from app.entities.devices.unit import Unit
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.agent import Agent
from app.entities.identity.enums import (
    AgentType,
    OwnershipType,
    PermissionEntities,
    UserRole,
)
from app.entities.repositories.enums import CredentialStatus
from app.entities.repositories.repository import Repo
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.resource_access import ResourceAccess
from app.use_cases.identity.ports.accounts import PermissionStore
from app.use_cases.identity.ports.credentials import RepositoryCredentialVault
from app.use_cases.shared.errors import NoAccessError


class Authorization:
    def __init__(
        self,
        permission_repo: PermissionStore,
        current_agent: Agent,
        credentials: RepositoryCredentialVault,
    ):
        self.permission_repo = permission_repo
        self.current_agent = current_agent
        self.credentials = credentials

    def check_access(
        self,
        allowed_agent_types: list[AgentType],
        allowed_roles: Sequence[UserRole] = (
            UserRole.USER,
            UserRole.ADMIN,
            UserRole.OWNER,
        ),
    ) -> None:
        if self.current_agent.type not in allowed_agent_types:
            msg = f"{self.current_agent.__class__.__name__} access not allowed, only for {allowed_agent_types}"
            raise NoAccessError(
                msg, code=ErrorCode.ACCESS_AGENT_TYPE_NOT_ALLOWED
            )

        if (
            self.current_agent.type == AgentType.USER
            and not self.role_is_allowed(
                self.current_agent.role, allowed_roles
            )
        ):
            msg = f"{self.current_agent.__class__.__name__} access not allowed, only for {allowed_roles}"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_ROLE_NOT_ALLOWED)

    @staticmethod
    def role_is_allowed(
        role: UserRole | str, allowed_roles: Sequence[UserRole]
    ) -> bool:
        order = (UserRole.USER, UserRole.ADMIN, UserRole.OWNER)
        try:
            level = order.index(role)
        except ValueError:
            return False

        required = [
            order.index(role) for role in allowed_roles if role in order
        ]
        if not required:
            return False
        return level >= min(required)

    def check_ownership(
        self, entity, ownership_types: list[OwnershipType]
    ) -> None:
        if (
            OwnershipType.CREATOR in ownership_types
            and self.current_agent.type == AgentType.USER
            and self.current_agent.uuid != entity.creator_uuid
        ):
            msg = f"{self.current_agent.__class__.__name__} is not creator this entity - {entity.__class__.__name__}."
            raise NoAccessError(msg, code=ErrorCode.ACCESS_NOT_CREATOR)
        if (
            OwnershipType.UNIT in ownership_types
            and self.current_agent.type == AgentType.UNIT
            and isinstance(entity, (Unit, UnitIO))
            and ResourceAccess.owner_uuid(entity, AgentType.UNIT)
            != self.current_agent.uuid
        ):
            msg = f"The Unit {self.current_agent.name} requesting the information does not have access to it"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_UNIT_REQUEST_DENIED)

        if (
            OwnershipType.UNIT_TO_INPUT_NODE in ownership_types
            and self.current_agent.type == AgentType.UNIT
            and isinstance(entity, UnitIO)
            and not entity.is_rewritable_input
        ):
            msg = "The Unit requesting the information does not have access to it"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_UNIT_INPUT_DENIED)

    def require_user_or_unit(self, level: str) -> None:
        if self.current_agent.type not in (AgentType.USER, AgentType.UNIT):
            msg = f"{level} visibility level is not allowed"
            raise NoAccessError(
                msg, code=ErrorCode.ACCESS_VISIBILITY_LEVEL_NOT_ALLOWED
            )

    def check_repo_visibility(self, check_entity) -> None:
        if (
            not check_entity.is_public_repository
            and self.current_agent.type == AgentType.BOT
        ):
            msg = "Private Repo is not allowed"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_PRIVATE_REPO)

    def check_visibility(self, check_entity: Unit | UnitIO | Repo) -> None:
        if isinstance(check_entity, Repo):
            self.check_repo_visibility(check_entity)
            return

        if ResourceAccess.can_view_without_grant(
            check_entity, self.current_agent
        ):
            return
        if ResourceAccess.can_have_private_grant(
            check_entity, self.current_agent
        ) and self.permission_repo.has_grant(
            PermissionEntities(self.current_agent.type),
            self.current_agent.uuid,
            ResourceAccess.resource_type(check_entity),
            check_entity.uuid,
        ):
            return

        self.require_user_or_unit(check_entity.visibility_level)
        msg = "Private visibility level is not allowed"
        raise NoAccessError(msg, code=ErrorCode.ACCESS_PRIVATE_VISIBILITY)

    def check_repo_access(self, check_entity):
        if not isinstance(check_entity, Repo):
            msg = "Only Repo entity"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_REPO_ONLY)

        if self.current_agent.type is not AgentType.USER:
            msg = "Repo operation allowed only for Users"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_REPO_USERS_ONLY)

        if not check_entity.is_public_repository:
            all_credentials_with_status = self.credentials.open(
                check_entity.cipher_credentials_private_repository
            )
            if not all_credentials_with_status.entries:
                msg = "This Repo has no Credentials"
                raise NoAccessError(
                    msg,
                    code=ErrorCode.ACCESS_REPO_NO_CREDENTIALS,
                )

            current_user_credentials = all_credentials_with_status.for_user(
                self.current_agent.uuid
            )

            if not current_user_credentials:
                msg = "This User has no external Platform Credentials for operation with Repo"
                raise NoAccessError(
                    msg, code=ErrorCode.ACCESS_NO_PLATFORM_CREDENTIALS
                )

            if current_user_credentials.status != CredentialStatus.VALID:
                msg = f"Status Credentials external Platform: {current_user_credentials.status}"
                raise NoAccessError(
                    msg, code=ErrorCode.ACCESS_PLATFORM_CREDENTIALS_STATUS
                )
