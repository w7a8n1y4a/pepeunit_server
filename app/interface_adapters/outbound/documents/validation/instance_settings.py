from dataclasses import asdict

from pydantic import ValidationError

from app.entities.instances.settings import InstanceSettings
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.json_value import JsonValue
from app.interface_adapters.shared.instance_settings import (
    InstanceSettingsData,
)
from app.interface_adapters.shared.validation_codes import (
    PydanticValidationCodes,
)
from app.use_cases.shared.errors import InstanceError


class PydanticInstanceSettingsPatch:
    @staticmethod
    def apply(
        settings: InstanceSettings, changes: dict[str, JsonValue]
    ) -> InstanceSettings:
        try:
            validated = InstanceSettingsData.model_validate(
                asdict(settings) | changes
            )
        except ValidationError as error:
            first = error.errors(include_input=False)[0]
            raise InstanceError(
                first["msg"],
                code=PydanticValidationCodes.code_from_validation(
                    first, ErrorCode.INSTANCE_SETTINGS_INVALID
                ),
            ) from error
        return InstanceSettings(uuid=settings.uuid, **validated.model_dump())
