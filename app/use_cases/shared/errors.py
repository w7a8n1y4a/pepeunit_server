from enum import Enum

from app.entities.shared.error_codes import ErrorCode


class ErrorKind(Enum):
    INVALID = "invalid"
    FORBIDDEN = "forbidden"
    FEATURE_DISABLED = "feature_disabled"


class ApplicationError(Exception):
    kind = ErrorKind.INVALID
    message_template: str

    def __init__(self, message: str, *, code: ErrorCode) -> None:
        self.raw_message = message
        self.error_code = int(code)
        self.message = self.message_template.format(message)
        super().__init__(f"{ErrorCode.console(code)}: {self.message}")


class NoAccessError(ApplicationError):
    kind = ErrorKind.FORBIDDEN
    message_template = "No Access: {}"


class ValidationError(ApplicationError):
    message_template = "Validation Error: {}"


class UserError(ApplicationError):
    message_template = "User Validation Error: {}"


class CustomPermissionError(ApplicationError):
    message_template = "Permission Validation Error: {}"


class GitRepoError(ApplicationError):
    message_template = "Git Repo Validation Error: {}"


class RepoError(ApplicationError):
    message_template = "Repo Validation Error: {}"


class UnitError(ApplicationError):
    message_template = "Unit Validation Error: {}"


class UnitIOError(ApplicationError):
    message_template = "UnitIO Validation Error: {}"


class DataPipeError(ApplicationError):
    message_template = "DataPipe Validation Error: {}"


class CustomJSONDecodeError(ApplicationError):
    message_template = "JSON Decode Error: {}"


class MqttError(ApplicationError):
    message_template = "MQTT Error: {}"


class UpdateError(ApplicationError):
    message_template = "Update Error: {}"


class CipherError(ApplicationError):
    message_template = "Cipher Error: {}"


class GitPlatformClientError(ApplicationError):
    message_template = "Git Platform Client Error: {}"


class GrafanaError(ApplicationError):
    message_template = "Grafana Error: {}"


class FeatureFlagError(ApplicationError):
    kind = ErrorKind.FEATURE_DISABLED
    message_template = "Feature Flag Error: {}"


class InstanceError(ApplicationError):
    message_template = "Instance Validation Error: {}"


class PeerError(ApplicationError):
    message_template = "Peer Validation Error: {}"


class OperationTaskError(ApplicationError):
    message_template = "Operation Task Validation Error: {}"


class NotificationError(ApplicationError):
    message_template = "Notification Validation Error: {}"


class LokiError(ApplicationError):
    message_template = "Loki Error: {}"


class UnitGroupError(ApplicationError):
    message_template = "Unit Group Validation Error: {}"


class ExternalServiceError(RuntimeError):
    pass
