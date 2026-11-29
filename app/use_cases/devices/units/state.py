import datetime as dt
import uuid as uuid_pkg

from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.ports.unit_storage import UnitStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.credentials import TextCipher
from app.use_cases.shared.validation.values import is_valid_object


class ReadUnitStateStorage:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        cipher: TextCipher,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.cipher = cipher
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID) -> str:
        self.identity.authorization.check_access(
            [AgentType.USER, AgentType.UNIT]
        )
        unit = self.unit_repository.get(uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_ownership(
            unit, [OwnershipType.CREATOR, OwnershipType.UNIT]
        )
        return (
            self.cipher.decrypt(unit.cipher_state_storage)
            if unit.cipher_state_storage
            else ""
        )


class StoreUnitState:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        cipher: TextCipher,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.cipher = cipher
        self.unit_repository = unit_repository

    def execute(self, uuid: uuid_pkg.UUID, state: str) -> None:
        self.identity.authorization.check_access(
            [AgentType.USER, AgentType.UNIT]
        )
        unit = self.unit_repository.get(uuid)
        is_valid_object(unit, NotFoundEntity.UNIT)
        self.identity.authorization.check_ownership(
            unit, [OwnershipType.CREATOR, OwnershipType.UNIT]
        )
        unit.cipher_state_storage = (
            self.cipher.encrypt(state) if state != "" else None
        )
        unit.last_update_datetime = dt.datetime.now(dt.UTC)
        self.unit_repository.update(unit.uuid, unit)
