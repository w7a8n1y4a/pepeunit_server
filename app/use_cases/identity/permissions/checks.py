from app.entities.identity.enums import PermissionEntities
from app.entities.identity.permission import PermissionGrant
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import CustomPermissionError


class PermissionResources:
    @staticmethod
    def validate_resource_type(resource_type: PermissionEntities) -> None:
        if not PermissionGrant.supports_resource(resource_type):
            msg = f"Resource type {resource_type.value} is invalid"
            raise CustomPermissionError(
                msg, code=ErrorCode.PERMISSION_RESOURCE_TYPE_INVALID
            )
