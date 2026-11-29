import base64
import copy
import json
import os
import uuid as uuid_pkg

from app.entities.devices.firmware_contract import ReservedEnvVariableName
from app.entities.devices.manifest.contract import FieldKey
from app.entities.devices.manifest.definition import (
    FieldDeclarations,
    ManifestDictionary,
    ManifestRuleError,
    UnitDefinition,
)
from app.entities.devices.unit import Unit
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import JsonPayload
from app.entities.shared.json_value import JsonValue
from app.use_cases.devices.units.access import IssueUnitToken
from app.use_cases.identity.ports.credentials import TextCipher
from app.use_cases.shared.errors import UnitError
from app.use_cases.shared.ports.configuration import (
    FirmwareEnvironment,
    InstanceConfiguration,
)
from app.use_cases.shared.validation.values import is_valid_json


class UnitEnvironment:
    def __init__(
        self,
        *,
        cipher: TextCipher,
        environment: FirmwareEnvironment,
        issue_unit_token: IssueUnitToken,
        runtime: InstanceConfiguration,
    ) -> None:
        self.cipher = cipher
        self.environment = environment
        self.issue_unit_token = issue_unit_token
        self.runtime = runtime

    def runtime_env(
        self, uuid: uuid_pkg.UUID, selected_commit: str
    ) -> dict[str, JsonValue]:
        instance = self.runtime.get()
        return {
            ReservedEnvVariableName.PU_DOMAIN: self.environment.pu_domain,
            ReservedEnvVariableName.PU_HTTP_TYPE: self.environment.pu_http_type,
            ReservedEnvVariableName.PU_APP_PREFIX: self.environment.pu_app_prefix,
            ReservedEnvVariableName.PU_API_ACTUAL_PREFIX: self.environment.pu_api_v1_prefix,
            ReservedEnvVariableName.PU_MQTT_HOST: self.environment.pu_mqtt_host,
            ReservedEnvVariableName.PU_MQTT_PORT: self.environment.pu_mqtt_port,
            ReservedEnvVariableName.PU_AUTH_TOKEN: self.issue_unit_token.execute(
                uuid
            ),
            ReservedEnvVariableName.PU_MQTT_KEEPALIVE: instance.pu_mqtt_keepalive,
            ReservedEnvVariableName.PU_STATE_SEND_INTERVAL: instance.pu_instance_unit_state_send_interval,
            ReservedEnvVariableName.PU_COMMIT_VERSION: selected_commit,
        }

    def generate_unified_env(
        self,
        unit: Unit,
        manifest: UnitDefinition,
        dictionary: ManifestDictionary,
        selected_commit: str,
        user_env_dict: dict[str, JsonValue] | None = None,
    ) -> dict[str, JsonValue]:
        fields = manifest.env | dictionary.env
        defaults = {
            name: field[FieldKey.DEFAULT]
            for name, field in fields.items()
            if FieldKey.DEFAULT in field
        }
        saved = {}
        if unit.cipher_env_dict:
            saved = self.require_env_object(
                is_valid_json(
                    self.cipher.decrypt(unit.cipher_env_dict),
                    JsonPayload.CIPHER_ENV,
                )
            )
        values = defaults | saved | (user_env_dict or {})
        for name in (
            ReservedEnvVariableName.PU_SECRET_KEY,
            ReservedEnvVariableName.PU_ENCRYPT_KEY,
        ):
            if name not in values:
                values[name] = base64.b64encode(os.urandom(32)).decode("ascii")
        values.update(self.runtime_env(unit.uuid, selected_commit))
        return {name: values[name] for name in fields if name in values}

    @staticmethod
    def require_env_object(env: JsonValue) -> dict[str, JsonValue]:
        if not isinstance(env, dict):
            msg = "Unit settings must be a JSON object"
            raise UnitError(msg, code=ErrorCode.GIT_REPO_ENV_JSON_INVALID)
        return env

    @staticmethod
    def env_fields(
        manifest: UnitDefinition, dictionary: ManifestDictionary
    ) -> FieldDeclarations:
        standard_fields = copy.deepcopy(dictionary.env)
        for field in standard_fields.values():
            manifest.apply_field_defaults(field, dictionary)
        return manifest.env | standard_fields

    @classmethod
    def validate_env(
        cls,
        manifest: UnitDefinition,
        dictionary: ManifestDictionary,
        env: dict[str, JsonValue],
    ) -> None:
        fields = cls.env_fields(manifest, dictionary)
        missing = [
            name
            for name, field in fields.items()
            if name not in env
            and (
                not field.get(
                    FieldKey.OPTIONAL, dictionary.defaults[FieldKey.OPTIONAL]
                )
            )
        ]
        if missing:
            msg = f"Required Unit settings are missing: {', '.join(missing)}"
            raise UnitError(msg, code=ErrorCode.GIT_REPO_ENV_UNRESOLVED)
        cls.validate_env_values(manifest, fields, env)

    @staticmethod
    def validate_env_values(
        manifest: UnitDefinition,
        fields: FieldDeclarations,
        env: dict[str, JsonValue],
    ) -> None:
        try:
            for name, field in fields.items():
                if name in env:
                    manifest.validate_literal(
                        field, env[name], (FieldKey.ENV, name)
                    )
            json.dumps(env, allow_nan=False, ensure_ascii=False).encode(
                "utf-8"
            )
        except ManifestRuleError as error:
            raise UnitError(
                str(error), code=ErrorCode.GIT_REPO_ENV_JSON_INVALID
            ) from error
        except ValueError as error:
            msg = "Unit settings must contain finite UTF-8 JSON values"
            raise UnitError(
                msg, code=ErrorCode.GIT_REPO_ENV_JSON_INVALID
            ) from error

    def save_validated_env(
        self,
        unit: Unit,
        manifest: UnitDefinition,
        dictionary: ManifestDictionary,
        env: dict[str, JsonValue],
    ) -> None:
        self.validate_env(manifest, dictionary, env)
        stored = dict(env)
        stored.pop(ReservedEnvVariableName.PU_COMMIT_VERSION.value, None)
        unit.cipher_env_dict = self.cipher.encrypt(json.dumps(stored))
