from app.entities.devices.manifest.definition import FieldDeclaration
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.enums import AgentType
from app.entities.shared.error_codes import ErrorCode
from app.entities.telemetry.data_pipe import DataPipeConfig, DataPipeIssue
from app.entities.telemetry.data_pipe_contract import ProcessingPolicyType
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.errors import DataPipeError, FeatureFlagError
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class DataPipeRestrictions:
    BYTES_PER_KIBIBYTE = 1_024

    def __init__(
        self,
        *,
        identity: RequestIdentity,
        runtime: InstanceConfiguration,
        time_window_sizes: list[int],
    ) -> None:
        self.identity = identity
        self.runtime = runtime
        self.time_window_sizes = time_window_sizes

    def configuration_issues(
        self, config: DataPipeConfig, field: FieldDeclaration | None
    ) -> list[DataPipeIssue]:
        max_bytes = (
            self.runtime.get().pu_mqtt_max_payload_size
            * self.BYTES_PER_KIBIBYTE
        )
        issues = config.check(max_bytes, self.time_window_sizes)
        if issues or field is None:
            return issues
        return config.check_unit_io(field, self.time_window_sizes)

    @staticmethod
    def is_valid_active_data_pipe(unit_io: UnitIO) -> None:
        if not unit_io.is_data_pipe_active:
            msg = "Data pipe is not active"
            raise DataPipeError(msg, code=ErrorCode.DATAPIPE_NOT_ACTIVE)

    @staticmethod
    def is_valid_filled_config(unit_io: UnitIO) -> None:
        if not unit_io.data_pipe_yml:
            msg = "Data pipe is not filled"
            raise DataPipeError(msg, code=ErrorCode.DATAPIPE_NOT_FILLED)

    @staticmethod
    def is_valid_policy(data_pipe_entity: DataPipeConfig) -> None:
        if (
            data_pipe_entity.processing_policy.policy_type
            == ProcessingPolicyType.LAST_VALUE
        ):
            msg = "LastValue type is not supported on this function"
            raise DataPipeError(
                msg, code=ErrorCode.DATAPIPE_LAST_VALUE_UNSUPPORTED
            )

    def check_data_pipe_preview_access(self) -> None:
        if not self.runtime.get().pu_ff_datapipe_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access(
            [AgentType.BOT, AgentType.USER, AgentType.UNIT, AgentType.BACKEND]
        )
