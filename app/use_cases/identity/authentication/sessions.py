from typing import Protocol

from app.entities.identity.agent import (
    Agent,
    AgentBackend,
    AgentBot,
    AgentGrafana,
    AgentGrafanaUnitIO,
    AgentUnit,
    AgentUser,
)
from app.entities.identity.enums import AgentStatus, AgentType
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.identity.ports.tokens import AgentTokens, TokenClaims
from app.use_cases.shared.errors import NoAccessError


class AgentSession(Protocol):
    current_agent: Agent
    has_expiration: bool


class TokenIdentity:
    def __init__(
        self,
        user_repo: UserStore,
        unit_repo: UnitStore,
        tokens: AgentTokens,
        jwt_token: str | None,
    ) -> None:
        self.user_repo = user_repo
        self.unit_repo = unit_repo
        self.current_agent: Agent = AgentBot()
        self.has_expiration = False
        if jwt_token:
            claims = tokens.decode(jwt_token)
            self.current_agent = self.get_agent(claims)
            self.has_expiration = claims.has_expiration

    def get_agent(self, claims: TokenClaims) -> Agent:
        match claims.agent_type:
            case AgentType.USER:
                user = self.user_repo.get(claims.uuid)
                if user is None:
                    msg = "User not found"
                    raise NoAccessError(
                        msg, code=ErrorCode.ACCESS_USER_NOT_FOUND
                    )
                agent = AgentUser.from_user(user)
            case AgentType.UNIT:
                unit = self.unit_repo.get(claims.uuid)
                if unit is None:
                    msg = "Unit not found"
                    raise NoAccessError(
                        msg, code=ErrorCode.ACCESS_UNIT_NOT_FOUND
                    )
                agent = AgentUnit.from_unit(unit)
            case AgentType.BACKEND if claims.domain:
                agent = AgentBackend(name=claims.domain)
            case AgentType.GRAFANA if claims.uuid is not None:
                agent = AgentGrafana(uuid=claims.uuid, name="grafana")
            case AgentType.GRAFANA_UNIT_IO if (
                claims.uuid is not None and claims.panel_uuid is not None
            ):
                agent = AgentGrafanaUnitIO(
                    uuid=claims.uuid,
                    name="grafana",
                    panel_uuid=claims.panel_uuid,
                )
            case _:
                msg = "Invalid agent type"
                raise NoAccessError(
                    msg,
                    code=ErrorCode.ACCESS_INVALID_AGENT_TYPE,
                )

        if agent.status == AgentStatus.BLOCKED:
            msg = "Agent is blocked or not found"
            raise NoAccessError(
                msg,
                code=ErrorCode.ACCESS_AGENT_BLOCKED_OR_NOT_FOUND,
            )
        return agent


class TelegramIdentity:
    def __init__(
        self, user_repo: UserStore, telegram_chat_id: str | None
    ) -> None:
        self.has_expiration = False
        self.current_agent: Agent = AgentBot()
        if not telegram_chat_id:
            return
        user = user_repo.get_user_by_telegram_id(telegram_chat_id)
        if user is None:
            msg = "User not found"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_USER_NOT_FOUND)
        agent = AgentUser.from_user(user)
        if agent.status == AgentStatus.BLOCKED:
            msg = "User is Blocked"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_USER_BLOCKED)
        self.current_agent = agent
