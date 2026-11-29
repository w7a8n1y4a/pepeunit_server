import asyncio
import uuid as uuid_pkg

from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.entities.telemetry.data_pipe import (
    DataPipeConfig,
    DataPipeIssue,
    DataPipeOptions,
)
from app.use_cases.devices.io.management import ReadUnitIO
from app.use_cases.devices.ports.messaging import MessageProcessorNotifier
from app.use_cases.devices.ports.unit_storage import UnitIOStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import DataPipeError, FeatureFlagError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.ports.documents import AsyncByteSource
from app.use_cases.shared.validation.values import is_valid_object
from app.use_cases.telemetry.data_pipe.manifest import ReadDataPipeField
from app.use_cases.telemetry.data_pipe.validation import DataPipeRestrictions
from app.use_cases.telemetry.ports.data_pipe import DataPipeDocuments


class ReadDataPipeOptions:
    def __init__(
        self,
        *,
        data_pipe_restrictions: DataPipeRestrictions,
        read_data_pipe_field: ReadDataPipeField,
        read_unit_io: ReadUnitIO,
        time_windows: list[int],
    ) -> None:
        self.data_pipe_restrictions = data_pipe_restrictions
        self.read_data_pipe_field = read_data_pipe_field
        self.read_unit_io = read_unit_io
        self.time_windows = time_windows

    def execute(self, uuid: uuid_pkg.UUID) -> DataPipeOptions:
        self.data_pipe_restrictions.check_data_pipe_preview_access()
        field = self.read_data_pipe_field.execute(
            self.read_unit_io.execute(uuid)
        )
        return DataPipeConfig.options_for_unit_io(field, self.time_windows)


class PreviewDataPipeConfig:
    def __init__(
        self,
        *,
        data_pipe_restrictions: DataPipeRestrictions,
        documents: DataPipeDocuments,
        read_data_pipe_field: ReadDataPipeField,
        read_unit_io: ReadUnitIO,
    ) -> None:
        self.data_pipe_restrictions = data_pipe_restrictions
        self.documents = documents
        self.read_data_pipe_field = read_data_pipe_field
        self.read_unit_io = read_unit_io

    async def execute(
        self, source: AsyncByteSource, *, uuid: uuid_pkg.UUID | None = None
    ) -> list[DataPipeIssue]:
        self.data_pipe_restrictions.check_data_pipe_preview_access()
        field = (
            self.read_data_pipe_field.execute(self.read_unit_io.execute(uuid))
            if uuid is not None
            else None
        )
        decoded = self.documents.decode(await source.read())
        if isinstance(decoded, list):
            return decoded
        return self.data_pipe_restrictions.configuration_issues(decoded, field)


class SaveDataPipeConfig:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        data_pipe_restrictions: DataPipeRestrictions,
        documents: DataPipeDocuments,
        notifier: MessageProcessorNotifier,
        read_data_pipe_field: ReadDataPipeField,
        runtime: InstanceConfiguration,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.identity = identity
        self.data_pipe_restrictions = data_pipe_restrictions
        self.documents = documents
        self.notifier = notifier
        self.read_data_pipe_field = read_data_pipe_field
        self.runtime = runtime
        self.unit_io_repository = unit_io_repository

    async def execute(
        self, uuid: uuid_pkg.UUID, source: AsyncByteSource
    ) -> None:
        if not self.runtime.get().pu_ff_datapipe_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        unit_io = self.unit_io_repository.get(uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        self.identity.authorization.check_ownership(
            unit_io, [OwnershipType.CREATOR]
        )
        self.data_pipe_restrictions.is_valid_active_data_pipe(unit_io)
        field = self.read_data_pipe_field.execute(unit_io)
        config = self.documents.decode(await source.read())
        issues = (
            config
            if isinstance(config, list)
            else self.data_pipe_restrictions.configuration_issues(
                config, field
            )
        )
        if issues:
            first = issues[0]
            raise DataPipeError(
                first.message, code=ErrorCode(first.error_code)
            )
        unit_io.data_pipe_yml = self.documents.dump(config)
        self.unit_io_repository.update(uuid, unit_io)
        await asyncio.to_thread(self.notifier.reload)


class DownloadDataPipeConfig:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        data_pipe_restrictions: DataPipeRestrictions,
        documents: DataPipeDocuments,
        runtime: InstanceConfiguration,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.identity = identity
        self.data_pipe_restrictions = data_pipe_restrictions
        self.documents = documents
        self.runtime = runtime
        self.unit_io_repository = unit_io_repository

    def execute(self, uuid: uuid_pkg.UUID) -> str:
        if not self.runtime.get().pu_ff_datapipe_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        unit_io = self.unit_io_repository.get(uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        self.identity.authorization.check_visibility(unit_io)
        self.data_pipe_restrictions.is_valid_active_data_pipe(unit_io)
        self.data_pipe_restrictions.is_valid_filled_config(unit_io)
        return self.documents.export_yaml(unit_io.data_pipe_yml)
