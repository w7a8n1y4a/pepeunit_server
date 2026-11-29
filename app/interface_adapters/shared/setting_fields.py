from pydantic import ValidationInfo


class SettingsValidationMixin:
    @staticmethod
    def require_non_empty(value: str, field_name: str) -> str:
        if not value.strip():
            msg = f"{field_name} must not be empty"
            raise ValueError(msg)
        return value

    @classmethod
    def require_host(cls, value: str, field_name: str) -> str:
        value = cls.require_non_empty(value, field_name)
        if "://" in value or "/" in value or " " in value:
            msg = f"{field_name} must be a hostname without a URL scheme"
            raise ValueError(msg)
        return value

    @staticmethod
    def require_path_prefix(value: str, field_name: str) -> str:
        if not value.startswith("/"):
            msg = f"{field_name} must start with '/'"
            raise ValueError(msg)
        if value != "/" and value.endswith("/"):
            msg = f"{field_name} must not end with '/'"
            raise ValueError(msg)
        return value

    @staticmethod
    def env_name(info: ValidationInfo) -> str:
        return info.field_name.upper()
