import uuid as uuid_pkg
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import jwt

from app.entities.identity.agent import Agent
from app.entities.identity.enums import AgentType
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.identity.authentication.claims import JwtClaim
from app.use_cases.identity.ports.tokens import TokenClaims
from app.use_cases.shared.errors import NoAccessError


class JwtTokens:
    ALGORITHM = "HS256"

    def __init__(
        self,
        secret: str,
        domain: str,
        token_seconds: Callable[[], int],
    ) -> None:
        self.secret = secret
        self.domain = domain
        self.token_seconds = token_seconds

    def issue(self, agent: Agent, expires: datetime | None = None) -> str:
        payload = {JwtClaim.AGENT_TYPE: agent.type}
        match agent.type:
            case AgentType.USER | AgentType.GRAFANA:
                payload[JwtClaim.UUID] = str(agent.uuid)
                payload[JwtClaim.EXPIRATION] = expires or (
                    datetime.now(UTC) + timedelta(seconds=self.token_seconds())
                )
            case AgentType.UNIT:
                payload[JwtClaim.UUID] = str(agent.uuid)
            case AgentType.BACKEND:
                payload[JwtClaim.DOMAIN] = self.domain
                if expires is not None:
                    payload[JwtClaim.EXPIRATION] = expires
            case AgentType.GRAFANA_UNIT_IO:
                payload[JwtClaim.UUID] = str(agent.uuid)
                payload[JwtClaim.PANEL_UUID] = str(agent.panel_uuid)
            case _:
                msg = "Unknown agent type"
                raise NoAccessError(
                    msg, code=ErrorCode.ACCESS_UNKNOWN_AGENT_TYPE
                )
        return jwt.encode(payload, self.secret, self.ALGORITHM)

    def decode(self, token: str) -> TokenClaims:
        try:
            payload = jwt.decode(
                token, self.secret, algorithms=[self.ALGORITHM]
            )
            return TokenClaims(
                agent_type=payload.get(JwtClaim.AGENT_TYPE),
                has_expiration=JwtClaim.EXPIRATION in payload,
                uuid=self.read_uuid(payload.get(JwtClaim.UUID)),
                domain=payload.get(JwtClaim.DOMAIN),
                panel_uuid=self.read_uuid(payload.get(JwtClaim.PANEL_UUID)),
            )
        except jwt.ExpiredSignatureError as error:
            msg = "Token expired"
            raise NoAccessError(
                msg, code=ErrorCode.ACCESS_TOKEN_EXPIRED
            ) from error
        except (jwt.InvalidTokenError, ValueError, TypeError) as error:
            msg = "Token is invalid"
            raise NoAccessError(
                msg, code=ErrorCode.ACCESS_TOKEN_INVALID
            ) from error

    @staticmethod
    def read_uuid(value: str | None) -> uuid_pkg.UUID | None:
        return uuid_pkg.UUID(value) if value is not None else None
