from app.entities.identity.enums import AgentType, UserRole
from app.entities.instances.settings import (
    InstanceSettings,
    InvalidInstanceSettings,
)
from app.entities.operations.enums import OperationTaskType
from app.entities.operations.task import OperationTask
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity
from app.entities.shared.json_value import JsonValue
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.operations.ports.instance import InstanceSettingsStore
from app.use_cases.operations.tasks.scheduling import CreateOperation
from app.use_cases.shared.errors import InstanceError
from app.use_cases.shared.ports.background import InstanceRestarter
from app.use_cases.shared.ports.documents import InstanceSettingsPatch
from app.use_cases.shared.validation.values import is_valid_object


class ReadInstanceSettings:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        instance_settings_repository: InstanceSettingsStore,
    ) -> None:
        self.identity = identity
        self.instance_settings_repository = instance_settings_repository

    def execute(self) -> InstanceSettings:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.OWNER]
        )
        row = self.instance_settings_repository.get(InstanceSettings.ROW_UUID)
        is_valid_object(row, NotFoundEntity.INSTANCE_SETTINGS)
        return row


class ChangeInstanceSettings:
    def __init__(
        self,
        *,
        grafana_credentials_available: bool,
        identity: RequestIdentity,
        instance_settings_repository: InstanceSettingsStore,
        patch: InstanceSettingsPatch,
    ) -> None:
        self.grafana_credentials_available = grafana_credentials_available
        self.identity = identity
        self.instance_settings_repository = instance_settings_repository
        self.patch = patch

    def execute(self, changes: dict[str, JsonValue]) -> InstanceSettings:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.OWNER]
        )
        row = self.instance_settings_repository.get(InstanceSettings.ROW_UUID)
        is_valid_object(row, NotFoundEntity.INSTANCE_SETTINGS)
        updated = self.patch.apply(row, changes)
        try:
            updated.validate_and_normalize()
        except InvalidInstanceSettings as error:
            raise InstanceError(str(error), code=error.code) from error
        if (
            updated.pu_ff_grafana_integration_enable
            and not self.grafana_credentials_available
        ):
            msg = "Grafana admin credentials are empty, pu_ff_grafana_integration_enable stays off"
            raise InstanceError(
                msg, code=ErrorCode.INSTANCE_SETTINGS_GRAFANA_CREDENTIALS
            )
        return self.instance_settings_repository.update(updated.uuid, updated)


class RequestInstanceRestart:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        create_operation: CreateOperation,
        restarter: InstanceRestarter,
    ) -> None:
        self.identity = identity
        self.create_operation = create_operation
        self.restarter = restarter

    def execute(self) -> OperationTask:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.OWNER]
        )
        task = self.create_operation.execute(OperationTaskType.REBOOT_INSTANCE)
        self.restarter.request_after_response()
        return task
