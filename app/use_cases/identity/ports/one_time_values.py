import uuid as uuid_pkg
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol


class OneTimeValues(Protocol):
    async def put(self, key: str, value: str, ttl: int) -> None: ...

    async def get(self, key: str) -> str | None: ...

    async def take(self, key: str) -> str | None: ...


@dataclass(frozen=True, slots=True, kw_only=True)
class GrafanaTicket:
    token: str
    path: str | None


class GrafanaTickets(Protocol):
    async def store(
        self, key: str, ticket: GrafanaTicket, ttl: int
    ) -> None: ...

    async def redeem(self, key: str) -> GrafanaTicket | None: ...


class GrafanaGrantKind(StrEnum):
    AUTHORIZATION_CODE = "grafana_authorization_code"
    ACCESS_TOKEN = "grafana_access_token"


@dataclass(frozen=True, slots=True, kw_only=True)
class GrafanaProfile:
    uuid: uuid_pkg.UUID
    name: str
    organization: str


class GrafanaGrants(Protocol):
    async def store(
        self,
        kind: GrafanaGrantKind,
        key: str,
        profile: GrafanaProfile,
        ttl: int,
    ) -> None: ...

    async def take(
        self, kind: GrafanaGrantKind, key: str
    ) -> GrafanaProfile | None: ...
