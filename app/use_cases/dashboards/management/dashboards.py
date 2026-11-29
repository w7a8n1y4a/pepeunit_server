import datetime as dt
import uuid as uuid_pkg

from app.entities.dashboards.dashboard import Dashboard
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.entities.shared.name import NamePolicy
from app.use_cases.dashboards.ports.storage import DashboardStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import FeatureFlagError, GrafanaError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.queries.filters import DashboardQuery
from app.use_cases.shared.validation.values import is_valid_object


class CreateDashboard:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        dashboard_repository: DashboardStore,
        name_policy: NamePolicy,
        runtime: InstanceConfiguration,
    ) -> None:
        self.identity = identity
        self.dashboard_repository = dashboard_repository
        self.name_policy = name_policy
        self.runtime = runtime

    def execute(self, name: str) -> Dashboard:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        if not self.name_policy.allows(name):
            msg = "Name is not correct"
            raise GrafanaError(msg, code=ErrorCode.GRAFANA_NAME_INVALID)
        dashboard = Dashboard(
            name=name,
            create_datetime=dt.datetime.now(dt.UTC),
            creator_uuid=self.identity.current_agent.uuid,
        )
        return self.dashboard_repository.create(dashboard)


class ReadDashboard:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        dashboard_repository: DashboardStore,
        runtime: InstanceConfiguration,
    ) -> None:
        self.identity = identity
        self.dashboard_repository = dashboard_repository
        self.runtime = runtime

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
        return dashboard


class ListDashboards:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        dashboard_repository: DashboardStore,
        runtime: InstanceConfiguration,
    ) -> None:
        self.identity = identity
        self.dashboard_repository = dashboard_repository
        self.runtime = runtime

    def execute(self, filters: DashboardQuery) -> tuple[int, list[Dashboard]]:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        count, dashboards = self.dashboard_repository.list(
            filters=filters, creator_uuid=self.identity.current_agent.uuid
        )
        return (count, dashboards)


class RemoveDashboard:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        dashboard_repository: DashboardStore,
        runtime: InstanceConfiguration,
    ) -> None:
        self.identity = identity
        self.dashboard_repository = dashboard_repository
        self.runtime = runtime

    def execute(self, uuid: uuid_pkg.UUID) -> None:
        if not self.runtime.get().pu_ff_grafana_integration_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        dashboard = self.dashboard_repository.get(uuid)
        is_valid_object(dashboard, NotFoundEntity.DASHBOARD)
        self.identity.authorization.check_ownership(
            dashboard, [OwnershipType.CREATOR]
        )
        self.dashboard_repository.delete(dashboard.uuid)
