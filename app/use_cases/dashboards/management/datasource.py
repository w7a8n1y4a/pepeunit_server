from app.entities.identity.enums import AgentType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.dashboards.ports.storage import PanelUnitIOLinks
from app.use_cases.dashboards.shared.results import DatasourceSample
from app.use_cases.devices.ports.unit_storage import UnitIOStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import FeatureFlagError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.queries.filters import DataPipeQuery, DatasourceQuery
from app.use_cases.shared.validation.values import is_valid_object
from app.use_cases.telemetry.data_pipe.validation import DataPipeRestrictions
from app.use_cases.telemetry.ports.data_pipe import DataPipeDocuments
from app.use_cases.telemetry.ports.monitoring import DataPipeSamples


class ReadDatasource:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        data_pipe_restrictions: DataPipeRestrictions,
        documents: DataPipeDocuments,
        panels_unit_ios_repository: PanelUnitIOLinks,
        runtime: InstanceConfiguration,
        samples: DataPipeSamples,
        unit_io_repository: UnitIOStore,
    ) -> None:
        self.identity = identity
        self.data_pipe_restrictions = data_pipe_restrictions
        self.documents = documents
        self.panels_unit_ios_repository = panels_unit_ios_repository
        self.runtime = runtime
        self.samples = samples
        self.unit_io_repository = unit_io_repository

    def execute(self, filters: DatasourceQuery) -> list[DatasourceSample]:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.GRAFANA_UNIT_IO])
        unit_io = self.unit_io_repository.get(self.identity.current_agent.uuid)
        is_valid_object(unit_io, NotFoundEntity.UNIT_IO)
        unit_io_panel = self.panels_unit_ios_repository.get_by_parent(
            unit_io.uuid, self.identity.current_agent.panel_uuid
        )
        is_valid_object(unit_io_panel, NotFoundEntity.PANELS_UNIT_IOS)
        self.data_pipe_restrictions.is_valid_active_data_pipe(unit_io)
        data_pipe_entity = self.documents.load(unit_io.data_pipe_yml)
        _, records = self.samples.list(
            DataPipeQuery(
                uuid=self.identity.current_agent.uuid,
                type=data_pipe_entity.processing_policy.policy_type,
                start_agg_window_datetime=filters.start_agg_datetime,
                end_agg_window_datetime=filters.end_agg_datetime,
                relative_time=filters.relative_time,
                order_by_create_date=filters.order_by_create_date,
                offset=filters.offset,
                limit=filters.limit,
            )
        )
        return [
            DatasourceSample.from_record(
                record,
                data_pipe_entity.filters.type_input_value,
                is_forced_to_json=unit_io_panel.is_forced_to_json,
            )
            for record in records
        ]
