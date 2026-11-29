from urllib.parse import urlparse


class EndpointUrl:
    HTTP_SCHEMES = ("http", "https")

    @staticmethod
    def require(value: str, schemes: tuple[str, ...], field_name: str) -> str:
        if not value.strip():
            msg = f"{field_name} must not be empty"
            raise ValueError(msg)
        parsed = urlparse(value)
        if parsed.scheme not in schemes:
            allowed = ", ".join(schemes)
            msg = f"{field_name} must use one of schemes: {allowed}"
            raise ValueError(msg)
        if not parsed.hostname:
            msg = f"{field_name} must include a hostname"
            raise ValueError(msg)
        return value
