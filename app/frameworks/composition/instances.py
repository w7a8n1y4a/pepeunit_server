from collections.abc import Callable

from app.frameworks.background.restart import restart
from app.frameworks.settings.environment import runtime, settings
from app.interface_adapters.outbound.clickhouse.instance_resources import (
    InstanceResourcesRepository,
)
from app.interface_adapters.outbound.documents.validation.instance_settings import (
    PydanticInstanceSettingsPatch,
)
from app.use_cases.instances.monitoring.history import (
    CollectInstanceResources,
    ReadInstanceResourceHistory,
)
from app.use_cases.instances.monitoring.metrics import ReadInstanceMetrics
from app.use_cases.instances.monitoring.traffic import ReadInstanceTraffic
from app.use_cases.instances.publication.snapshot import (
    PublishInstance,
    ReadPublishedInstance,
)
from app.use_cases.instances.publication.state import BuildPublishedInstance
from app.use_cases.instances.settings.manage import (
    ChangeInstanceSettings,
    ReadInstanceSettings,
    RequestInstanceRestart,
)
from app.use_cases.instances.shared.results import InstanceDescriptor
from app.use_cases.notifications.delivery.resource_alerts import (
    NotifyResourceLimits,
)
from app.use_cases.operations.api_e2e.launch import ScheduleApiE2ETests
from app.use_cases.operations.tasks.scheduling import (
    CreateOperation,
    StartOperation,
)


class InstancesComposition:
    def instances_factories(self) -> dict[type, Callable[[], object]]:
        return {
            ReadInstanceSettings: self.make_read_instance_settings,
            ChangeInstanceSettings: self.make_change_instance_settings,
            RequestInstanceRestart: self.make_request_instance_restart,
            ReadInstanceResourceHistory: self.make_read_instance_resource_history,
            CollectInstanceResources: self.make_collect_instance_resources,
            ReadInstanceTraffic: self.make_read_instance_traffic,
            ReadInstanceMetrics: self.make_read_instance_metrics,
            PublishInstance: self.make_publish_instance,
            ReadPublishedInstance: self.make_read_published_instance,
            BuildPublishedInstance: self.make_build_published_instance,
            ScheduleApiE2ETests: self.make_schedule_api_e2_e_tests,
        }

    def make_read_instance_settings(self) -> ReadInstanceSettings:
        return ReadInstanceSettings(
            identity=self.identity,
            instance_settings_repository=self.instance_settings_repository,
        )

    def make_change_instance_settings(self) -> ChangeInstanceSettings:
        return ChangeInstanceSettings(
            grafana_credentials_available=bool(
                settings.pu_grafana_admin_user
                and settings.pu_grafana_admin_password
            ),
            identity=self.identity,
            instance_settings_repository=self.instance_settings_repository,
            patch=PydanticInstanceSettingsPatch(),
        )

    def make_request_instance_restart(self) -> RequestInstanceRestart:
        return RequestInstanceRestart(
            identity=self.identity,
            create_operation=self.resolve(CreateOperation),
            restarter=restart,
        )

    def make_read_instance_resource_history(
        self,
    ) -> ReadInstanceResourceHistory:
        return ReadInstanceResourceHistory(
            identity=self.identity,
            repository=InstanceResourcesRepository(self.client, self.db),
        )

    def make_collect_instance_resources(self) -> CollectInstanceResources:
        return CollectInstanceResources(
            notify_resource_limits=self.resolve(NotifyResourceLimits),
            repository=InstanceResourcesRepository(self.client, self.db),
            runtime=runtime,
        )

    def make_read_instance_traffic(self) -> ReadInstanceTraffic:
        return ReadInstanceTraffic(
            identity=self.identity,
            repository=InstanceResourcesRepository(self.client, self.db),
            runtime=runtime,
        )

    def make_read_instance_metrics(self) -> ReadInstanceMetrics:
        return ReadInstanceMetrics(
            identity=self.identity,
            cache=self.processes.metrics,
            link_repository=self.link_repository,
            repo_repository=self.repo_repository,
            unit_io_repository=self.unit_io_repository,
            unit_repository=self.unit_repository,
            user_repository=self.user_repository,
        )

    def make_publish_instance(self) -> PublishInstance:
        return PublishInstance(
            build_published_instance=self.resolve(BuildPublishedInstance),
            instance_cache_repository=self.processes.federation,
            repo_repository=self.repo_repository,
        )

    def make_read_published_instance(self) -> ReadPublishedInstance:
        return ReadPublishedInstance(
            instance_cache_repository=self.processes.federation
        )

    def make_build_published_instance(self) -> BuildPublishedInstance:
        return BuildPublishedInstance(
            descriptor=InstanceDescriptor(
                name=settings.project_name,
                version=settings.version,
                description=settings.description,
                license=settings.license,
                swagger=f"{settings.pu_link_prefix}/docs",
                grafana=f"{settings.pu_link}/grafana/",
                pu_mqtt_host=settings.pu_mqtt_host,
                pu_mqtt_port=settings.pu_mqtt_port,
                pu_mqtt_secure=settings.pu_mqtt_secure,
                pu_time_window_sizes=list(settings.pu_time_window_sizes),
            ),
            operation_task_repository=self.operation_task_repository,
            read_instance_metrics=self.resolve(ReadInstanceMetrics),
            runtime=runtime,
        )

    def make_schedule_api_e2_e_tests(self) -> ScheduleApiE2ETests:
        return ScheduleApiE2ETests(
            identity=self.identity,
            start_operation=self.resolve(StartOperation),
        )
