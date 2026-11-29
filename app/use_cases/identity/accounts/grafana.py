import datetime as dt
import secrets
import uuid as uuid_pkg

from app.entities.identity.agent import AgentGrafana
from app.entities.identity.enums import AgentType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.dashboards.ports.storage import GrafanaGateway
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.identity.ports.one_time_values import (
    GrafanaTicket,
    GrafanaTickets,
)
from app.use_cases.identity.ports.tokens import AgentTokens
from app.use_cases.shared.errors import FeatureFlagError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.validation.values import is_valid_object


class EnsureGrafanaOrganization:
    def __init__(
        self,
        *,
        grafana_repository: GrafanaGateway,
        user_repository: UserStore,
    ) -> None:
        self.grafana_repository = grafana_repository
        self.user_repository = user_repository

    def execute(self, uuid: uuid_pkg.UUID) -> str:
        user = self.user_repository.get(uuid)
        is_valid_object(user, NotFoundEntity.USER)
        if user.grafana_org_id:
            grafana_name = self.grafana_repository.get_org_name(
                user.grafana_org_id
            )
            if grafana_name:
                if grafana_name != user.hash_public_key:
                    self.grafana_repository.rename_org(
                        user.grafana_org_id, user.hash_public_key
                    )
                self.grafana_repository.ensure_org_member(
                    user, user.grafana_org_id
                )
                return user.grafana_org_id
        org_id = self.grafana_repository.create_org_if_not_exists(user)
        user.grafana_org_id = org_id
        self.user_repository.update(user.uuid, user)
        return org_id


class CreateGrafanaTicket:
    GRAFANA_TICKET_BYTES = 32

    GRAFANA_TICKET_TTL = 60

    GRAFANA_SESSION_LIFETIME = dt.timedelta(seconds=120)

    def __init__(
        self,
        *,
        grafana_tickets: GrafanaTickets,
        issue_grafana_token: IssueGrafanaToken,
        runtime: InstanceConfiguration,
    ) -> None:
        self.grafana_tickets = grafana_tickets
        self.issue_grafana_token = issue_grafana_token
        self.runtime = runtime

    async def execute(self, path: str | None) -> str:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        grafana_token = self.issue_grafana_token.execute(
            self.GRAFANA_SESSION_LIFETIME
        )
        ticket = secrets.token_urlsafe(self.GRAFANA_TICKET_BYTES)
        await self.grafana_tickets.store(
            ticket,
            GrafanaTicket(token=grafana_token, path=path),
            self.GRAFANA_TICKET_TTL,
        )
        return ticket


class IssueGrafanaToken:
    def __init__(
        self, *, identity: RequestIdentity, tokens: AgentTokens
    ) -> None:
        self.identity = identity
        self.tokens = tokens

    def execute(self, lifetime: dt.timedelta | None = None) -> str:
        self.identity.authorization.check_access([AgentType.USER])
        current_user = self.identity.current_agent
        expires = (
            None if lifetime is None else dt.datetime.now(dt.UTC) + lifetime
        )
        return self.tokens.issue(
            AgentGrafana(uuid=current_user.uuid, name=current_user.name),
            expires,
        )
