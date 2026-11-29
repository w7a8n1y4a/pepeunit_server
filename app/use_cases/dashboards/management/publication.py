import datetime as dt
import uuid as uuid_pkg

from app.entities.dashboards.dashboard import Dashboard
from app.entities.dashboards.enums import DashboardStatus
from app.entities.identity.agent import AgentGrafanaUnitIO
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.entities.telemetry.data_pipe import ProcessingPolicyConfig
from app.entities.telemetry.data_pipe_contract import ProcessingPolicyType
from app.use_cases.dashboards.ports.storage import (
    DashboardStore,
    GrafanaGateway,
)
from app.use_cases.dashboards.shared.results import (
    DashboardPublicationPanel,
    DashboardTarget,
    DatasourceSample,
    PanelUnitIO,
)
from app.use_cases.identity.accounts.grafana import EnsureGrafanaOrganization
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.tokens import AgentTokens
from app.use_cases.shared.errors import (
    ExternalServiceError,
    FeatureFlagError,
    GrafanaError,
)
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.queries.filters import DataPipeQuery
from app.use_cases.shared.validation.values import is_valid_object
from app.use_cases.telemetry.ports.data_pipe import DataPipeDocuments
from app.use_cases.telemetry.ports.monitoring import DataPipeSamples


class PublishDashboard:
    AGGREGATION_LOOKBACK = dt.timedelta(days=30)
    EXAMPLE_SAMPLE_LIMIT = 1

    def __init__(
        self,
        *,
        identity: RequestIdentity,
        dashboard_repository: DashboardStore,
        documents: DataPipeDocuments,
        ensure_grafana_organization: EnsureGrafanaOrganization,
        grafana_repository: GrafanaGateway,
        runtime: InstanceConfiguration,
        samples: DataPipeSamples,
        tokens: AgentTokens,
    ) -> None:
        self.identity = identity
        self.dashboard_repository = dashboard_repository
        self.documents = documents
        self.ensure_grafana_organization = ensure_grafana_organization
        self.grafana_repository = grafana_repository
        self.runtime = runtime
        self.samples = samples
        self.tokens = tokens

    def execute(self, uuid: uuid_pkg.UUID) -> Dashboard:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        dashboard = self.dashboard_repository.get(uuid)
        is_valid_object(dashboard, NotFoundEntity.DASHBOARD)
        self.identity.authorization.check_ownership(
            dashboard, [OwnershipType.CREATOR]
        )
        _, panels = self.dashboard_repository.get_dashboard_panels(uuid)
        if not panels:
            msg = "Dashboard does not have Panels"
            raise GrafanaError(
                msg, code=ErrorCode.GRAFANA_DASHBOARD_HAS_NO_PANELS
            )
        publication = []
        for panel in panels:
            targets = [
                self.prepare_target(panel.uuid, unit_io)
                for unit_io in panel.unit_ios_for_panel
            ]
            publication.append(
                DashboardPublicationPanel(
                    type=panel.type, title=panel.title, targets=targets
                )
            )
        dashboard.sync_status = DashboardStatus.PROCESSING
        dashboard.sync_error = None
        dashboard.sync_last_datetime = dt.datetime.now(dt.UTC)
        organization_id = self.ensure_grafana_organization.execute(
            self.identity.current_agent.uuid
        )
        try:
            sync_result = self.grafana_repository.sync_dashboard(
                organization_id, dashboard, publication
            )
        except (ExternalServiceError, GrafanaError) as error:
            dashboard.sync_status = DashboardStatus.ERROR
            dashboard.sync_error = str(error)
        else:
            dashboard.dashboard_url = sync_result.url
            dashboard.inc_last_version = sync_result.version
            dashboard.sync_status = DashboardStatus.SUCCESS
        return self.dashboard_repository.update(dashboard.uuid, dashboard)

    def prepare_target(
        self, panel_uuid: uuid_pkg.UUID, link: PanelUnitIO
    ) -> DashboardTarget:
        unit_io = link.unit_io
        if not unit_io.is_data_pipe_active:
            msg = f"{link.unit_with_unit_io_name} has no active DataPipe"
            raise GrafanaError(msg, code=ErrorCode.GRAFANA_NO_ACTIVE_DATAPIPE)

        config = self.documents.load(unit_io.data_pipe_yml)
        _, records = self.samples.list(
            DataPipeQuery(
                uuid=unit_io.uuid,
                type=config.processing_policy.policy_type,
                limit=self.EXAMPLE_SAMPLE_LIMIT,
            )
        )
        value = (
            DatasourceSample.read_value(
                records[0].state,
                config.filters.type_input_value,
                is_forced_to_json=link.is_forced_to_json,
            )
            if records
            else None
        )
        return DashboardTarget(
            token=self.tokens.issue(
                AgentGrafanaUnitIO(
                    uuid=unit_io.uuid, panel_uuid=panel_uuid, name="grafana"
                )
            ),
            example_value=value,
            lookback=self.lookback(config.processing_policy),
        )

    @classmethod
    def lookback(cls, policy: ProcessingPolicyConfig) -> dt.timedelta | None:
        if policy.policy_type == ProcessingPolicyType.TIME_WINDOW:
            return dt.timedelta(seconds=policy.time_window_size)
        if policy.policy_type == ProcessingPolicyType.AGGREGATION:
            return cls.AGGREGATION_LOOKBACK
        return None
