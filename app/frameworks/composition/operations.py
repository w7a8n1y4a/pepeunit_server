from collections.abc import Callable

from app.frameworks.background.jobs import BackgroundJobs
from app.frameworks.settings.environment import runtime, settings
from app.use_cases.devices.units.history import ClearUnitHistory
from app.use_cases.operations.api_e2e.cleanup import (
    ClearApiE2EData,
    RemoveTestAccount,
)
from app.use_cases.operations.api_e2e.names import ApiE2EDataNames
from app.use_cases.operations.api_e2e.resources import TestAccountCleanup
from app.use_cases.operations.tasks.lifecycle import (
    FailOperation,
    FinishOperation,
    RecordInstanceStarted,
)
from app.use_cases.operations.tasks.reports import WriteOperationReport
from app.use_cases.operations.tasks.scheduling import (
    CreateOperation,
    EnforceOperationCooldown,
    StartOperation,
)


class OperationsComposition:
    def operations_factories(self) -> dict[type, Callable[[], object]]:
        return {
            StartOperation: self.make_start_operation,
            CreateOperation: self.make_create_operation,
            EnforceOperationCooldown: self.make_enforce_operation_cooldown,
            FinishOperation: self.make_finish_operation,
            FailOperation: self.make_fail_operation,
            RecordInstanceStarted: self.make_record_instance_started,
            WriteOperationReport: self.make_write_operation_report,
            ClearApiE2EData: self.make_clear_api_e2_e_data,
            RemoveTestAccount: self.make_remove_test_account,
            TestAccountCleanup: self.make_test_account_cleanup,
        }

    def make_start_operation(self) -> StartOperation:
        return StartOperation(
            create_operation=self.resolve(CreateOperation),
            dispatcher=BackgroundJobs(self.composition),
        )

    def make_create_operation(self) -> CreateOperation:
        return CreateOperation(
            identity=self.identity,
            operation_task_repository=self.operation_task_repository,
            write_operation_report=self.resolve(WriteOperationReport),
        )

    def make_enforce_operation_cooldown(self) -> EnforceOperationCooldown:
        return EnforceOperationCooldown(
            operation_task_repository=self.operation_task_repository
        )

    def make_finish_operation(self) -> FinishOperation:
        return FinishOperation(
            operation_task_repository=self.operation_task_repository,
            write_operation_report=self.resolve(WriteOperationReport),
        )

    def make_fail_operation(self) -> FailOperation:
        return FailOperation(finish_operation=self.resolve(FinishOperation))

    def make_record_instance_started(self) -> RecordInstanceStarted:
        return RecordInstanceStarted(
            finish_operation=self.resolve(FinishOperation),
            operation_task_repository=self.operation_task_repository,
        )

    def make_write_operation_report(self) -> WriteOperationReport:
        return WriteOperationReport(
            notification_repository=self.notification_repository,
            runtime=runtime,
        )

    def make_clear_api_e2_e_data(self) -> ClearApiE2EData:
        return ClearApiE2EData(
            identity=self.identity,
            names=ApiE2EDataNames(
                settings.pu_domain,
                f"{settings.pu_link_prefix_and_v1}/instances/current",
            ),
            peers=self.peer_repository,
            test_account_cleanup=self.resolve(TestAccountCleanup),
            users=self.user_repository,
        )

    def make_remove_test_account(self) -> RemoveTestAccount:
        return RemoveTestAccount(
            identity=self.identity,
            names=ApiE2EDataNames(
                settings.pu_domain,
                f"{settings.pu_link_prefix_and_v1}/instances/current",
            ),
            test_account_cleanup=self.resolve(TestAccountCleanup),
            users=self.user_repository,
        )

    def make_test_account_cleanup(self) -> TestAccountCleanup:
        return TestAccountCleanup(
            clear_unit_history=self.resolve(ClearUnitHistory),
            git_worktrees=self.git_repo_repository,
            grafana=self.grafana_repository,
            names=ApiE2EDataNames(
                settings.pu_domain,
                f"{settings.pu_link_prefix_and_v1}/instances/current",
            ),
            notifier=self.notifier,
            repos=self.repo_repository,
            runtime=runtime,
            unit_ios=self.unit_io_repository,
            units=self.unit_repository,
            users=self.user_repository,
        )
