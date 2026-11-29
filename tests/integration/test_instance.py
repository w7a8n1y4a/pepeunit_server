from dataclasses import replace
from datetime import UTC, datetime, timedelta
from subprocess import Popen
from unittest.mock import MagicMock, Mock

import pytest

from app.entities.identity.agent import AgentBackend, AgentUser
from app.entities.identity.enums import UserRole
from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.error_codes import ErrorCode
from app.frameworks.cli import api_e2e
from app.frameworks.cli.api_e2e import ApiE2ERunner
from app.frameworks.settings.environment import runtime, settings
from app.use_cases.instances.monitoring import history, traffic
from app.use_cases.instances.monitoring.history import (
    CollectInstanceResources,
    ReadInstanceResourceHistory,
)
from app.use_cases.instances.monitoring.metrics import ReadInstanceMetrics
from app.use_cases.instances.monitoring.traffic import ReadInstanceTraffic
from app.use_cases.instances.shared.resources import LogporterUsage
from app.use_cases.shared.errors import NoAccessError
from app.use_cases.telemetry.ports.monitoring import ResourceMonitor
from tests.integration.conftest import IsolatedData


def test_cached_public_metrics_exclude_private_units_and_outputs(
    data: IsolatedData,
) -> None:
    creator = data.user()
    repo = data.repository(creator)
    public = data.unit(
        creator, repo, "public", visibility=VisibilityLevel.PUBLIC
    )
    private = data.unit(creator, repo, "private")
    data.output(public, "current")
    data.output(private, "current")
    with data.composition.open() as scope:
        metrics = scope.resolve(ReadInstanceMetrics)
        total = metrics.execute()
        published = metrics.execute(is_api=False, public_only=True)
        assert (total.unit_count, total.unit_io_count) == (2, 2)
        assert (published.unit_count, published.unit_io_count) == (1, 1)
        assert published.user_count == total.user_count

    with data.composition.open() as scope:
        metrics = scope.resolve(ReadInstanceMetrics)
        assert metrics.execute() == total
        assert metrics.execute(is_api=False, public_only=True) == published

    backend = AgentBackend(name=settings.pu_domain)
    token = data.composition.processes.tokens.issue(backend)
    with data.composition.open(token) as scope:
        with pytest.raises(NoAccessError) as rejected:
            scope.resolve(ReadInstanceMetrics).execute()
        assert (
            rejected.value.error_code
            == ErrorCode.ACCESS_AGENT_TYPE_NOT_ALLOWED
        )


def test_backend_runner_uses_the_api_e2e_path_for_an_owner(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    owner = AgentUser.from_user(data.user(UserRole.OWNER))
    process = MagicMock(spec=Popen)
    process.__enter__.return_value = process
    process.stdout = iter(())
    process.wait.return_value = 0
    popen = MagicMock(return_value=process)
    monkeypatch.setattr(api_e2e.subprocess, "Popen", popen)

    status, log = ApiE2ERunner().run(owner, arguments=("tests/unit",))

    assert (status, log) == (0, "")
    popen.assert_called_once()
    command = popen.call_args.args[0]
    assert command[1:] == [
        "-u",
        "-m",
        "pytest",
        "tests/api_e2e",
        "-c",
        "tests/api_e2e/pytest.ini",
        "-v",
        "-m",
        "not launcher",
    ]


def test_resource_history_and_traffic_use_each_samples_stored_speed_limit(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    token = data.token(data.user(UserRole.OWNER))
    boundary = datetime.now(UTC).replace(
        day=1, hour=0, minute=0, second=0, microsecond=0
    )
    clock = Mock(wraps=datetime)
    monkeypatch.setattr(history, "datetime", clock)
    monkeypatch.setattr(traffic, "datetime", clock)
    instance = replace(
        runtime.get(),
        pu_instance_network_traffic_reset_day=1,
        pu_instance_network_monthly_traffic_limit=48_000,
    )
    monkeypatch.setattr(runtime, "get", Mock(return_value=instance))
    monitor = Mock(spec=ResourceMonitor)
    measurements = [(2_000, 800), (4_000, 100), (10_000, 300)]
    with data.composition.open() as scope:
        collect = scope.resolve(CollectInstanceResources)
        for minute, (speed_limit, rate) in enumerate(measurements):
            moment = boundary + timedelta(minutes=minute)
            clock.now.return_value = moment + timedelta(seconds=17)
            instance.pu_instance_network_speed_limit = speed_limit
            monitor.sample.return_value = LogporterUsage(20, 30, rate)
            collect.execute(monitor)
            monitor.sample.assert_called_with(moment)

    with data.composition.open(token) as scope:
        read = scope.resolve(ReadInstanceResourceHistory)
        next_minute = boundary + timedelta(minutes=1)
        samples = read.execute(boundary, next_minute)
        assert [sample.create_datetime for sample in samples] == [boundary]
        assert samples[0].pg_disk_percent > 0
        assert (
            read.execute(boundary + timedelta(microseconds=1), next_minute)
            == []
        )
        total = scope.resolve(ReadInstanceTraffic).execute()
        assert total.period_start == boundary
        assert total.elapsed_minutes == total.sampled_minutes == 2
        assert total.estimated_bytes == 24_000
        assert total.limit_percent == 50
