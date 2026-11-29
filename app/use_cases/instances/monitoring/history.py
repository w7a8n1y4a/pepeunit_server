from datetime import UTC, datetime, timedelta

from app.entities.identity.enums import AgentType, UserRole
from app.entities.instances.enums import InstanceResourceMetric
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.instances.shared.resources import InstanceResourceSample
from app.use_cases.notifications.delivery.resource_alerts import (
    NotifyResourceLimits,
)
from app.use_cases.shared.errors import InstanceError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.telemetry.ports.monitoring import (
    ResourceMonitor,
    ResourceSamples,
)


class ReadInstanceResourceHistory:
    RETENTION = timedelta(days=90)

    def __init__(
        self, *, identity: RequestIdentity, repository: ResourceSamples
    ) -> None:
        self.identity = identity
        self.repository = repository

    def execute(
        self, start: datetime, end: datetime
    ) -> list[InstanceResourceSample]:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.OWNER]
        )
        if start >= end:
            msg = "Start of the resource history period must precede its end"
            raise InstanceError(
                msg, code=ErrorCode.INSTANCE_RESOURCE_PERIOD_INVALID
            )
        now = datetime.now(UTC)
        start = max(start, now - self.RETENTION)
        end = min(end, now)
        return self.repository.list_samples(start, end) if start < end else []


class CollectInstanceResources:
    def __init__(
        self,
        *,
        notify_resource_limits: NotifyResourceLimits,
        repository: ResourceSamples,
        runtime: InstanceConfiguration,
    ) -> None:
        self.notify_resource_limits = notify_resource_limits
        self.repository = repository
        self.runtime = runtime

    def execute(self, logporter: ResourceMonitor) -> None:
        moment = datetime.now(UTC).replace(second=0, microsecond=0)
        instance = self.runtime.get()
        usage = logporter.sample(moment)
        if usage is None:
            return
        pg_bytes, cc_bytes = self.repository.database_sizes()
        sample = InstanceResourceSample(
            create_datetime=moment,
            cpu_percent=usage.cpu_percent,
            ram_percent=usage.ram_percent,
            network_width_percent=100
            * usage.network_bytes_per_second
            / instance.pu_instance_network_speed_limit,
            pu_instance_network_speed_limit=instance.pu_instance_network_speed_limit,
            pg_disk_percent=100
            * pg_bytes
            / instance.pu_instance_pg_size_limit,
            cc_disk_percent=100
            * cc_bytes
            / instance.pu_instance_cc_size_limit,
        )
        self.repository.insert(sample)
        if instance.pu_ff_notification_enable:
            self.notify_resource_limits.execute(
                {
                    InstanceResourceMetric.CPU: sample.cpu_percent,
                    InstanceResourceMetric.RAM: sample.ram_percent,
                    InstanceResourceMetric.NETWORK_WIDTH: sample.network_width_percent,
                    InstanceResourceMetric.POSTGRESQL: sample.pg_disk_percent,
                    InstanceResourceMetric.CLICKHOUSE: sample.cc_disk_percent,
                },
                moment,
            )
