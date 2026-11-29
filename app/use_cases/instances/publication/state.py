from datetime import UTC, datetime

from app.entities.operations.enums import (
    IntegrationTestsStatus,
    OperationTaskStatus,
    OperationTaskType,
)
from app.use_cases.instances.monitoring.metrics import ReadInstanceMetrics
from app.use_cases.instances.shared.results import (
    InstanceDescriptor,
    PublishedInstance,
    PublishedInstanceState,
)
from app.use_cases.operations.ports.instance import OperationTaskStore
from app.use_cases.operations.shared.e2e_results import IntegrationTestsStats
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class BuildPublishedInstance:
    def __init__(
        self,
        *,
        descriptor: InstanceDescriptor,
        operation_task_repository: OperationTaskStore,
        read_instance_metrics: ReadInstanceMetrics,
        runtime: InstanceConfiguration,
    ) -> None:
        self.descriptor = descriptor
        self.operation_task_repository = operation_task_repository
        self.read_instance_metrics = read_instance_metrics
        self.runtime = runtime

    def execute(self) -> PublishedInstance:
        metrics = self.read_instance_metrics.execute(
            is_api=False, public_only=True
        )
        state = self.get_integration_tests_state()
        reboot = self.operation_task_repository.get_latest_by_type(
            OperationTaskType.REBOOT_INSTANCE
        )
        if reboot and reboot.status == OperationTaskStatus.SUCCESS.value:
            state.last_successful_start_datetime = reboot.finish_datetime
        return PublishedInstance.from_instance(
            self.descriptor, self.runtime.get(), state, metrics
        )

    def get_integration_tests_state(self) -> PublishedInstanceState:
        state = PublishedInstanceState(instance_datetime=datetime.now(UTC))
        latest_task = self.operation_task_repository.get_latest_by_type(
            OperationTaskType.INTEGRATION_TESTS
        )
        if not latest_task:
            return state
        success_percentage = IntegrationTestsStats.from_result(
            latest_task.result
        ).success_percentage
        state.integration_tests_datetime = (
            latest_task.start_datetime or latest_task.create_datetime
        )
        state.integration_tests_status = self.get_integration_tests_status(
            OperationTaskStatus(latest_task.status), success_percentage
        )
        state.integration_tests_success_percentage = success_percentage
        return state

    @staticmethod
    def get_integration_tests_status(
        task_status: OperationTaskStatus, success_percentage: float | None
    ) -> IntegrationTestsStatus:
        if task_status == OperationTaskStatus.RUNNING:
            return IntegrationTestsStatus.RUNNING
        if task_status == OperationTaskStatus.SUCCESS:
            return IntegrationTestsStatus.SUCCESS
        if not success_percentage:
            return IntegrationTestsStatus.ERROR
        return IntegrationTestsStatus.WARNING
