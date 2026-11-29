from calendar import monthrange
from datetime import UTC, datetime, timedelta

from app.entities.identity.enums import AgentType, UserRole
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.instances.shared.resources import (
    InstanceNetworkTraffic,
    InstanceResourceSample,
)
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.telemetry.ports.monitoring import ResourceSamples


class ReadInstanceTraffic:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        repository: ResourceSamples,
        runtime: InstanceConfiguration,
    ) -> None:
        self.identity = identity
        self.repository = repository
        self.runtime = runtime

    def execute(self) -> InstanceNetworkTraffic:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.OWNER]
        )
        instance = self.runtime.get()
        now = datetime.now(UTC).replace(second=0, microsecond=0)
        start, end = self.traffic_period(
            now, instance.pu_instance_network_traffic_reset_day
        )
        sample_count, estimated_bytes = self.repository.network_traffic(
            start, now
        )
        limit = instance.pu_instance_network_monthly_traffic_limit
        return InstanceNetworkTraffic(
            period_start=start,
            period_end=end,
            sampled_minutes=sample_count,
            elapsed_minutes=int((now - start).total_seconds())
            // InstanceResourceSample.INTERVAL_SECONDS,
            estimated_bytes=estimated_bytes,
            limit_bytes=limit,
            limit_percent=100 * estimated_bytes / limit,
        )

    @classmethod
    def traffic_period(
        cls, now: datetime, reset_day: int
    ) -> tuple[datetime, datetime]:
        month = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        current = cls.traffic_boundary(month, reset_day)
        if now < current:
            previous = (month - timedelta(days=1)).replace(day=1)
            return (cls.traffic_boundary(previous, reset_day), current)
        next_month = month + timedelta(
            days=monthrange(month.year, month.month)[1]
        )
        return (current, cls.traffic_boundary(next_month, reset_day))

    @staticmethod
    def traffic_boundary(month: datetime, reset_day: int) -> datetime:
        return month.replace(
            day=min(reset_day, monthrange(month.year, month.month)[1])
        )
