import uuid as uuid_pkg
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from app.entities.identity.agent import Agent


@dataclass(frozen=True, slots=True, kw_only=True)
class TokenClaims:
    agent_type: str | None
    has_expiration: bool
    uuid: uuid_pkg.UUID | None
    domain: str | None
    panel_uuid: uuid_pkg.UUID | None


class AgentTokens(Protocol):
    def issue(self, agent: Agent, expires: datetime | None = None) -> str: ...

    def decode(self, token: str) -> TokenClaims: ...


@dataclass(frozen=True, slots=True, kw_only=True)
class ChallengeClaims:
    user_uuid: uuid_pkg.UUID
    public_key_hash: str
    nonce: str


class ChallengeTokens(Protocol):
    def issue(self, claims: ChallengeClaims, expires: datetime) -> str: ...

    def decode(self, token: str) -> ChallengeClaims: ...


class IdentitySignature(Protocol):
    def canonical_key(self, public_key: str) -> tuple[str, str]: ...

    def verify(self, public_key: str, data: str, signature: str) -> None: ...
