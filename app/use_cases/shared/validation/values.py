import json
import uuid as uuid_pkg
from json import JSONDecodeError
from typing import Any

from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import (
    JsonPayload,
    NotFoundEntity,
    UuidEntity,
)
from app.use_cases.shared.errors import CustomJSONDecodeError, ValidationError


def is_valid_object(obj: Any, entity: NotFoundEntity) -> None:
    if obj:
        return
    msg = f"{entity} does not exist"
    raise ValidationError(msg, code=ErrorCode.not_found[entity])


def is_valid_json(
    json_str: str,
    name: JsonPayload,
    code: ErrorCode | None = None,
) -> dict:
    try:
        return json.loads(json_str)
    except JSONDecodeError as err:
        resolved = code if code is not None else ErrorCode.json_invalid[name]
        msg = f"Data {name} is invalid"
        raise CustomJSONDecodeError(msg, code=resolved) from err


def is_valid_uuid(
    uuid: str | uuid_pkg.UUID,
    entity: UuidEntity,
) -> uuid_pkg.UUID:
    if isinstance(uuid, uuid_pkg.UUID):
        return uuid

    try:
        return uuid_pkg.UUID(uuid)
    except ValueError as err:
        msg = f"{entity} '{uuid}' is not a UUID"
        raise ValidationError(
            msg, code=ErrorCode.uuid_invalid[entity]
        ) from err


def is_valid_visibility_level(parent_obj: Any, child_objs: list) -> None:
    for child_obj in child_objs:
        if (
            VisibilityLevel(parent_obj.visibility_level).rank
            > VisibilityLevel(child_obj.visibility_level).rank
        ):
            msg = (
                "The visibility level of the parent object "
                f"{parent_obj.__class__.__name__} is lower than that of "
                f"the child object {child_obj.__class__.__name__}"
            )
            raise ValidationError(
                msg,
                code=ErrorCode.UNIT_VISIBILITY_PARENT_BELOW_CHILD,
            )
