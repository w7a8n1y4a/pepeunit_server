import asyncio
import datetime as dt
import uuid as uuid_pkg
from dataclasses import asdict

from app.entities.devices.unit_io import UnitIO
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.io.constraints import UnitIORestrictions
from app.use_cases.devices.ports.messaging import MessageProcessorNotifier
from app.use_cases.devices.ports.unit_storage import UnitIOStore, UnitStore
from app.use_cases.devices.units.commands import ChangeUnitIO
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import UnitIOError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.queries.filters import UnitIOQuery
from app.use_cases.shared.validation.values import (
    is_valid_object,
    is_valid_visibility_level,
)


class ReadUnitIO:
    def __init__(
        self, *, identity: RequestIdentity, unit_io_repository: UnitIOStore
    ) -> None:
        self.identity = identity
        self.unit_io_repository = unit_io_repository

    def execute(self, uuid: uuid_pkg.UUID) -> UnitIO:
        self.identity.authorization.check_access(
            [AgentType.BOT, AgentType.USER, AgentType.UNIT]
        )
        unit_io = self.unit_io_repository.get(uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        self.identity.authorization.check_visibility(unit_io)
        return unit_io


class ListUnitIOs:
    def __init__(
        self, *, identity: RequestIdentity, unit_io_repository: UnitIOStore
    ) -> None:
        self.identity = identity
        self.unit_io_repository = unit_io_repository

    def execute(self, filters: UnitIOQuery) -> tuple[int, list[UnitIO]]:
        self.identity.authorization.check_access(
            [AgentType.BOT, AgentType.USER, AgentType.UNIT]
        )
        return self.unit_io_repository.list(
            filters, viewer=self.identity.current_agent
        )


class ChangeUnitIOSettings:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        notifier: MessageProcessorNotifier,
        runtime: InstanceConfiguration,
        unit_io_repository: UnitIOStore,
        unit_io_restrictions: UnitIORestrictions,
        unit_repository: UnitStore,
    ) -> None:
        self.identity = identity
        self.notifier = notifier
        self.runtime = runtime
        self.unit_io_repository = unit_io_repository
        self.unit_io_restrictions = unit_io_restrictions
        self.unit_repository = unit_repository

    async def execute(self, uuid: uuid_pkg.UUID, data: ChangeUnitIO) -> UnitIO:
        self.identity.authorization.check_access([AgentType.USER])
        unit_io = self.unit_io_repository.get(uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        self.identity.authorization.check_ownership(
            unit_io, [OwnershipType.CREATOR]
        )
        if data.is_rewritable_input is not None:
            self.unit_io_restrictions.is_valid_input_unit_io(unit_io)
        if data.max_connections is not None and data.max_connections < 1:
            msg = "max_connections must be at least 1"
            raise UnitIOError(msg, code=ErrorCode.UNIT_IO_MAX_CONNECTIONS)
        for field, value in asdict(data).items():
            if value is not None:
                setattr(unit_io, field, value)
        is_valid_visibility_level(
            self.unit_repository.get(unit_io.unit_uuid), [unit_io]
        )
        unit_io.last_update_datetime = dt.datetime.now(dt.UTC)
        unit_io_updated = self.unit_io_repository.update(uuid, unit_io)
        if (
            self.runtime.get().pu_ff_datapipe_enable
            and data.is_data_pipe_active is not None
        ):
            await asyncio.to_thread(self.notifier.reload)
        return unit_io_updated


class StoreUnitIOState:
    def __init__(self, *, unit_io_repository: UnitIOStore) -> None:
        self.unit_io_repository = unit_io_repository

    def execute(self, unit_io_uuid: uuid_pkg.UUID, state: str) -> UnitIO:
        unit_io = self.unit_io_repository.get(unit_io_uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        unit_io.state = state
        unit_io.last_update_datetime = dt.datetime.now(dt.UTC)
        return self.unit_io_repository.update(unit_io.uuid, unit_io)
