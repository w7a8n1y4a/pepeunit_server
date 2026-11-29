import uuid as uuid_pkg
from dataclasses import dataclass, field

from app.entities.devices.unit import Unit
from app.entities.identity.enums import AgentStatus, AgentType, UserRole
from app.entities.identity.user import User


@dataclass(frozen=True, slots=True, kw_only=True)
class Agent:
    uuid: uuid_pkg.UUID
    name: str
    type: AgentType
    status: AgentStatus
    role: UserRole | None = None
    panel_uuid: uuid_pkg.UUID | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AgentUser(Agent):
    type: AgentType = AgentType.USER
    login: str | None = None
    grafana_org_id: str | None = None

    @classmethod
    def from_user(cls, user: User) -> AgentUser:
        return cls(
            uuid=user.uuid,
            name=user.login or str(user.uuid),
            status=AgentStatus(user.status),
            role=UserRole(user.role),
            login=user.login,
            grafana_org_id=user.grafana_org_id,
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class AgentUnit(Agent):
    type: AgentType = AgentType.UNIT
    status: AgentStatus = AgentStatus.VERIFIED

    @classmethod
    def from_unit(cls, unit: Unit) -> AgentUnit:
        return cls(uuid=unit.uuid, name=unit.name)


@dataclass(frozen=True, slots=True, kw_only=True)
class AgentBot(Agent):
    uuid: uuid_pkg.UUID = field(default_factory=uuid_pkg.uuid4)
    name: str = "bot"
    status: AgentStatus = AgentStatus.UNVERIFIED
    type: AgentType = AgentType.BOT


@dataclass(frozen=True, slots=True, kw_only=True)
class AgentBackend(Agent):
    uuid: uuid_pkg.UUID = field(init=False)
    type: AgentType = AgentType.BACKEND
    status: AgentStatus = AgentStatus.VERIFIED

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "uuid", uuid_pkg.uuid5(uuid_pkg.NAMESPACE_DNS, self.name)
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class AgentGrafana(Agent):
    type: AgentType = AgentType.GRAFANA
    status: AgentStatus = AgentStatus.VERIFIED


@dataclass(frozen=True, slots=True, kw_only=True)
class AgentGrafanaUnitIO(Agent):
    type: AgentType = AgentType.GRAFANA_UNIT_IO
    status: AgentStatus = AgentStatus.VERIFIED
