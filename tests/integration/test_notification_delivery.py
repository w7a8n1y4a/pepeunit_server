import asyncio
import uuid as uuid_pkg
from datetime import UTC, datetime, time, timedelta
from unittest.mock import Mock

import pytest
from redis import Redis

from app.entities.identity.enums import UserRole
from app.entities.instances.enums import InstanceResourceMetric
from app.entities.notifications.enums import NotificationType
from app.entities.notifications.notification import Notification
from app.entities.notifications.preferences import NotificationSettings
from app.entities.operations.enums import (
    OperationTaskStatus,
    OperationTaskType,
)
from app.entities.telemetry.enums import LogLevel
from app.interface_adapters.shared.notification_message import (
    NotificationMessageData,
)
from app.use_cases.notifications.delivery import reports
from app.use_cases.notifications.delivery.reports import (
    GenerateScheduledNotifications,
)
from app.use_cases.notifications.delivery.resource_alerts import (
    NotifyResourceLimits,
)
from app.use_cases.notifications.delivery.worker import (
    DeliverPendingNotifications,
)
from app.use_cases.notifications.shared.payloads import BackendErrorGroup
from app.use_cases.operations.tasks.lifecycle import FinishOperation
from app.use_cases.operations.tasks.scheduling import CreateOperation
from app.use_cases.telemetry.ports.monitoring import BackendLogs
from tests.integration.conftest import IsolatedData


def test_daily_reports_use_the_schedule_roles_and_clickhouse_errors(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    admin, viewer = data.user(UserRole.ADMIN), data.user()
    controller = data.unit(viewer, data.repository(viewer), "controller")
    now = datetime.now(UTC)
    scheduled = datetime.combine(
        now.date(),
        time.fromisoformat(NotificationSettings.DEFAULT_SCHEDULE),
        UTC,
    )
    timestamp = scheduled - timedelta(minutes=1)
    expiration = now + timedelta(days=1)
    clock = Mock(wraps=datetime)
    clock.now.return_value = scheduled
    monkeypatch.setattr(reports, "datetime", clock)
    loki = Mock(spec=BackendLogs)
    loki.backend_error_groups.return_value = [
        BackendErrorGroup(count=2, message="backend error")
    ]
    with data.composition.open() as scope:
        scope.client.execute(
            "INSERT INTO unit_logs (uuid, unit_uuid, level, text, create_datetime, expiration_datetime) VALUES",
            [
                (
                    uuid_pkg.uuid4(),
                    controller.uuid,
                    level.value,
                    "device log",
                    timestamp,
                    expiration,
                )
                for level in [LogLevel.ERROR, LogLevel.CRITICAL, LogLevel.INFO]
            ],
        )
        scope.loki_repository = loki
        emitted = scope.resolve(GenerateScheduledNotifications).execute()
        assert {(item.user_uuid, item.type) for item in emitted} == {
            (admin.uuid, NotificationType.INSTANCE_DAILY_STATE),
            (viewer.uuid, NotificationType.UNIT_DAILY_SUMMARY),
        }
    with data.composition.open() as scope:
        assert (
            asyncio.run(scope.resolve(DeliverPendingNotifications).execute())
            == 2
        )
    with data.composition.open() as scope:
        stored = {
            item.user_uuid: item
            for item in scope.notification_repository.get_all()
        }
        assert stored[admin.uuid].small_text == "Instance has 2 errors"
        assert stored[viewer.uuid].small_text == "Unit has 2 errors"
        assert controller.name in (stored[viewer.uuid].table_text or "")


def test_resource_warning_honors_limit_and_cooldown_and_targets_owner(
    data: IsolatedData,
) -> None:
    owner = data.user(UserRole.OWNER)
    data.user(UserRole.ADMIN)
    now = datetime.now(UTC)
    metric = InstanceResourceMetric.POSTGRESQL
    with data.composition.open() as scope:
        notify = scope.resolve(NotifyResourceLimits)
        notify.execute({metric: 90}, now)
        assert scope.notification_repository.get_all() == []
        notify.execute({metric: 95}, now)
        notify.execute({metric: 99}, now + timedelta(minutes=1))
    with data.composition.open() as scope:
        (notice,) = scope.notification_repository.get_all()
        assert notice.user_uuid == owner.uuid
        assert notice.type == NotificationType.INSTANCE_RESOURCE_LIMIT
        assert notice.data == {"metrics": {metric: 95}}


def test_notification_worker_skips_a_locked_row_and_delivers_it_after_release(
    data: IsolatedData, redis: Redis
) -> None:
    owner = data.user(UserRole.OWNER)
    now = datetime.now(UTC)
    with data.composition.open() as scope:
        first, second = [
            scope.notification_repository.create(
                Notification(
                    user_uuid=owner.uuid,
                    type=NotificationType.INSTANCE_RESOURCE_LIMIT,
                    data={
                        "metrics": {InstanceResourceMetric.POSTGRESQL: load}
                    },
                    create_datetime=now + timedelta(seconds=offset),
                )
            )
            for offset, load in enumerate((95, 96))
        ]

    with data.composition.open() as waiting_worker:
        ((locked, _, _),) = (
            waiting_worker.notification_repository.lock_unprocessed(1)
        )
        assert locked.uuid == first.uuid
        with data.composition.open() as worker:
            worker.db.connection().exec_driver_sql(
                "SET LOCAL lock_timeout = '2s'"
            )
            deliver = worker.resolve(DeliverPendingNotifications)
            assert asyncio.run(deliver.execute()) == 1
            assert asyncio.run(deliver.execute()) == 0

    with data.composition.open() as worker:
        deliver = worker.resolve(DeliverPendingNotifications)
        assert asyncio.run(deliver.execute()) == 1
        assert asyncio.run(deliver.execute()) == 0
        assert {
            notice.uuid
            for notice in worker.notification_repository.get_all()
            if notice.is_processed
        } == {first.uuid, second.uuid}

    stream = data.composition.processes.notification_stream
    assert [
        NotificationMessageData.model_validate_json(
            fields[stream.EVENT.encode()]
        ).uuid
        for _, fields in redis.xrange(stream.stream_name(owner.uuid))
    ] == [second.uuid, first.uuid]


def test_finished_api_e2e_task_keeps_the_full_log_in_notification_body(
    data: IsolatedData,
) -> None:
    owner = data.user(UserRole.OWNER)
    log = "Unique child process report\n" + ("record\n" * 500)
    with data.composition.open(data.token(owner)) as scope:
        task = scope.resolve(CreateOperation).execute(
            OperationTaskType.INTEGRATION_TESTS
        )
    with data.composition.open() as scope:
        scope.resolve(FinishOperation).execute(
            task.uuid, OperationTaskStatus.ERROR, log
        )
        assert (
            asyncio.run(scope.resolve(DeliverPendingNotifications).execute())
            == 2
        )
    with data.composition.open() as scope:
        (report,) = [
            notice
            for notice in scope.notification_repository.get_all()
            if notice.small_text == "IntegrationTests: Error"
        ]
        assert report.user_uuid == owner.uuid
        assert report.big_text == log
        assert "Unique child process report" not in (report.table_text or "")
