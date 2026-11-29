import uuid as uuid_pkg

from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.enums import OrderByDate
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.devices.io.results import PipeDataPage
from app.use_cases.devices.ports.unit_storage import UnitIOStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import DataPipeError, FeatureFlagError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.ports.documents import AsyncByteSource
from app.use_cases.shared.queries.filters import DataPipeQuery
from app.use_cases.shared.validation.values import is_valid_object
from app.use_cases.telemetry.data_pipe.validation import DataPipeRestrictions
from app.use_cases.telemetry.ports.data_pipe import (
    DataPipeCsv,
    DataPipeCsvArchive,
    DataPipeDocuments,
)
from app.use_cases.telemetry.ports.monitoring import DataPipeSamples


class ReadDataPipeSamples:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        data_pipe_repository: DataPipeSamples,
        runtime: InstanceConfiguration,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.identity = identity
        self.data_pipe_repository = data_pipe_repository
        self.runtime = runtime
        self.unit_io_repository = unit_io_repository

    def execute(self, filters: DataPipeQuery) -> PipeDataPage:
        if not self.runtime.get().pu_ff_datapipe_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access(
            [AgentType.USER, AgentType.UNIT]
        )
        unit_io = self.unit_io_repository.get(filters.uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        self.identity.authorization.check_ownership(
            unit_io, [OwnershipType.CREATOR, OwnershipType.UNIT]
        )
        count, pipe_data = self.data_pipe_repository.list(filters=filters)
        return PipeDataPage(count=count, pipe_data=pipe_data)


class ClearDataPipeSamples:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        data_pipe_repository: DataPipeSamples,
        runtime: InstanceConfiguration,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.identity = identity
        self.data_pipe_repository = data_pipe_repository
        self.runtime = runtime
        self.unit_io_repository = unit_io_repository

    def execute(self, uuid: uuid_pkg.UUID) -> None:
        if not self.runtime.get().pu_ff_datapipe_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        unit_io = self.unit_io_repository.get(uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        self.identity.authorization.check_ownership(
            unit_io, [OwnershipType.CREATOR]
        )
        self.data_pipe_repository.bulk_delete([unit_io.uuid])


class ExportDataPipeSamples:
    def __init__(
        self,
        *,
        archive: DataPipeCsvArchive,
        identity: RequestIdentity,
        data_pipe_repository: DataPipeSamples,
        data_pipe_restrictions: DataPipeRestrictions,
        documents: DataPipeDocuments,
        runtime: InstanceConfiguration,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.archive = archive
        self.identity = identity
        self.data_pipe_repository = data_pipe_repository
        self.data_pipe_restrictions = data_pipe_restrictions
        self.documents = documents
        self.runtime = runtime
        self.unit_io_repository = unit_io_repository

    def execute(self, uuid: uuid_pkg.UUID) -> str:
        if not self.runtime.get().pu_ff_datapipe_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access(
            [AgentType.USER, AgentType.UNIT]
        )
        unit_io = self.unit_io_repository.get(uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        self.identity.authorization.check_ownership(
            unit_io, [OwnershipType.CREATOR, OwnershipType.UNIT]
        )
        self.data_pipe_restrictions.is_valid_active_data_pipe(unit_io)
        self.data_pipe_restrictions.is_valid_filled_config(unit_io)
        data_pipe_entity = self.documents.load(unit_io.data_pipe_yml)
        self.data_pipe_restrictions.is_valid_policy(data_pipe_entity)
        _, samples = self.data_pipe_repository.list(
            filters=DataPipeQuery(
                uuid=uuid,
                type=data_pipe_entity.processing_policy.policy_type,
                order_by_create_date=OrderByDate.asc,
            )
        )
        if not samples:
            msg = "No data found"
            raise DataPipeError(msg, code=ErrorCode.DATAPIPE_NO_DATA)
        return self.archive.write(samples)


class ImportDataPipeSamples:
    IMPORT_BATCH_SIZE = 5000

    def __init__(
        self,
        *,
        identity: RequestIdentity,
        csv: DataPipeCsv,
        data_pipe_repository: DataPipeSamples,
        data_pipe_restrictions: DataPipeRestrictions,
        documents: DataPipeDocuments,
        runtime: InstanceConfiguration,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.identity = identity
        self.csv = csv
        self.data_pipe_repository = data_pipe_repository
        self.data_pipe_restrictions = data_pipe_restrictions
        self.documents = documents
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
        self.data_pipe_restrictions.is_valid_filled_config(unit_io)
        data_pipe_entity = self.documents.load(unit_io.data_pipe_yml)
        self.data_pipe_restrictions.is_valid_policy(data_pipe_entity)
        records = [
            record
            async for record in self.csv.read(
                data_pipe_entity, unit_io.uuid, source
            )
        ]
        self.data_pipe_repository.bulk_delete([unit_io.uuid])
        for offset in range(0, len(records), self.IMPORT_BATCH_SIZE):
            self.data_pipe_repository.bulk_create(
                data_pipe_entity.processing_policy.policy_type,
                records[offset : offset + self.IMPORT_BATCH_SIZE],
            )
