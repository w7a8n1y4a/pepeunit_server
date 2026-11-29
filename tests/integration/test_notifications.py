from datetime import UTC, datetime, timedelta, tzinfo

import pytest

from app.entities.identity.enums import UserRole
from app.entities.notifications.enums import NotificationType
from app.entities.notifications.notification import Notification
from app.entities.operations.enums import (
    OperationTaskStatus,
    OperationTaskType,
)
from app.use_cases.notifications.delivery import retention
from app.use_cases.notifications.delivery.retention import (
    DeleteExpiredDataPipeAlerts,
)
from app.use_cases.operations.tasks.lifecycle import RecordInstanceStarted
from app.use_cases.operations.tasks.scheduling import CreateOperation
from tests.integration.conftest import IsolatedData


class FrozenDateTime(datetime):
    @classmethod
    def now(cls, tz: tzinfo | None = None) -> datetime:
        return datetime(2026, 1, 15, 12, 30, tzinfo=UTC).astimezone(tz)


def test_retention_deletes_only_expired_data_pipe_alerts_across_batches(
    data: IsolatedData, monkeypatch: pytest.MonkeyPatch
) -> None:
    user = data.user()
    now = FrozenDateTime.now(UTC)
    cutoff = now - DeleteExpiredDataPipeAlerts.DATA_PIPE_ALERT_RETENTION
    monkeypatch.setattr(retention, "datetime", FrozenDateTime)
    expired_count = (
        DeleteExpiredDataPipeAlerts.DATA_PIPE_ALERT_CLEANUP_BATCH_SIZE + 1
    )
    expired = [
        Notification(
            user_uuid=user.uuid,
            type=NotificationType.DATA_PIPE_ALERT,
            create_datetime=cutoff - timedelta(microseconds=i + 1),
            is_processed=i % 2 == 0,
            is_read=i % 2 == 0,
        )
        for i in range(expired_count)
    ]
    retained = [
        Notification(
            user_uuid=user.uuid, type=kind, create_datetime=created_at
        )
        for kind, created_at in (
            (NotificationType.DATA_PIPE_ALERT, cutoff),
            (
                NotificationType.DATA_PIPE_ALERT,
                cutoff + timedelta(microseconds=1),
            ),
            (
                NotificationType.INSTANCE_DAILY_STATE,
                cutoff - timedelta(days=1),
            ),
        )
    ]
    with data.composition.open() as scope:
        inserted = scope.notification_repository.bulk_create(
            expired + retained
        )
        assert len(inserted) == expired_count + len(retained)
        scope.db.connection().exec_driver_sql("SET TIME ZONE 'Europe/Moscow'")
        try:
            cleanup = scope.resolve(DeleteExpiredDataPipeAlerts)
            assert cleanup.execute() == expired_count
            assert cleanup.execute() == 0
        finally:
            scope.db.rollback()
            scope.db.connection().exec_driver_sql("RESET TIME ZONE")
            scope.db.commit()

    with data.composition.open() as scope:
        remaining = scope.notification_repository.get_all()
        assert {row.uuid for row in remaining} == {
            row.uuid for row in retained
        }


def test_startup_finishes_the_pending_reboot_once(data: IsolatedData) -> None:
    owner = data.user(UserRole.OWNER)
    with data.composition.open(data.token(owner)) as scope:
        task = scope.resolve(CreateOperation).execute(
            OperationTaskType.REBOOT_INSTANCE
        )
        assert task.status == OperationTaskStatus.RUNNING
    with data.composition.open() as scope:
        scope.resolve(RecordInstanceStarted).execute()

    with data.composition.open() as scope:
        finished = scope.operation_task_repository.get(task.uuid)
        assert finished is not None
        assert finished.status == OperationTaskStatus.SUCCESS
        assert finished.result == "Instance started"
        assert finished.finish_datetime is not None
        finished_at = finished.finish_datetime
        scope.resolve(RecordInstanceStarted).execute()
    with data.composition.open() as scope:
        finished = scope.operation_task_repository.get(task.uuid)
        assert finished is not None
        assert finished.finish_datetime == finished_at
