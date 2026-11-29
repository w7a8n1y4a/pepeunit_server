import uuid as uuid_pkg
from dataclasses import dataclass
from typing import ClassVar

from app.entities.identity.enums import AgentType, UserStatus
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.identity.accounts.grafana import EnsureGrafanaOrganization
from app.use_cases.identity.accounts.profiles import ReadUser
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.one_time_values import (
    GrafanaGrantKind,
    GrafanaGrants,
    GrafanaProfile,
    GrafanaTicket,
    GrafanaTickets,
)
from app.use_cases.shared.errors import FeatureFlagError, NoAccessError
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class RedeemGrafanaTicket:
    def __init__(
        self, tickets: GrafanaTickets, runtime: InstanceConfiguration
    ) -> None:
        self.tickets = tickets
        self.runtime = runtime

    async def execute(self, ticket: str) -> GrafanaTicket | None:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            return None
        return await self.tickets.redeem(ticket)


@dataclass(frozen=True, slots=True, kw_only=True)
class GrafanaClient:
    REGISTERED_CLIENT_ID: ClassVar[str] = "grafana"

    client_id: str
    redirect_uri: str


class AuthorizeGrafanaClient:
    CODE_TTL_SECONDS = 60

    def __init__(
        self,
        *,
        identity: RequestIdentity,
        client: GrafanaClient,
        ensure_organization: EnsureGrafanaOrganization,
        grants: GrafanaGrants,
        read_user: ReadUser,
        runtime: InstanceConfiguration,
    ) -> None:
        self.identity = identity
        self.client = client
        self.ensure_organization = ensure_organization
        self.grants = grants
        self.read_user = read_user
        self.runtime = runtime

    async def execute(self, client: GrafanaClient) -> str | None:
        if client != self.client:
            return None
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.GRAFANA])
        user = self.read_user.execute(self.identity.current_agent.uuid)
        if user.status == UserStatus.BLOCKED:
            msg = "Agent is blocked or not found"
            raise NoAccessError(
                msg, code=ErrorCode.ACCESS_AGENT_BLOCKED_OR_NOT_FOUND
            )
        self.ensure_organization.execute(user.uuid)
        code = str(uuid_pkg.uuid4())
        await self.grants.store(
            GrafanaGrantKind.AUTHORIZATION_CODE,
            code,
            GrafanaProfile(
                uuid=user.uuid,
                name=user.login or str(user.uuid),
                organization=user.hash_public_key,
            ),
            self.CODE_TTL_SECONDS,
        )
        return code


@dataclass(frozen=True, slots=True, kw_only=True)
class GrafanaAccessToken:
    value: str
    expires_in: int


class ExchangeGrafanaCode:
    TOKEN_TTL_SECONDS = 60

    def __init__(self, grants: GrafanaGrants) -> None:
        self.grants = grants

    async def execute(self, code: str) -> GrafanaAccessToken | None:
        profile = await self.grants.take(
            GrafanaGrantKind.AUTHORIZATION_CODE, code
        )
        if profile is None:
            return None
        token = str(uuid_pkg.uuid4())
        await self.grants.store(
            GrafanaGrantKind.ACCESS_TOKEN,
            token,
            profile,
            self.TOKEN_TTL_SECONDS,
        )
        return GrafanaAccessToken(
            value=token, expires_in=self.TOKEN_TTL_SECONDS
        )


class ReadGrafanaProfile:
    def __init__(
        self, grants: GrafanaGrants, runtime: InstanceConfiguration
    ) -> None:
        self.grants = grants
        self.runtime = runtime

    async def execute(self, token: str) -> GrafanaProfile | None:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            return None
        return await self.grants.take(GrafanaGrantKind.ACCESS_TOKEN, token)
