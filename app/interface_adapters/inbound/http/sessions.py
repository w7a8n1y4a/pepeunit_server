import enum
from dataclasses import dataclass

from starlette.requests import Request
from starlette.responses import Response


class CookieName(str, enum.Enum):
    """
    All Cookies names
    """

    PEPEUNIT_GRAFANA = "PepeunitGrafana"


@dataclass(frozen=True, slots=True, kw_only=True)
class GrafanaSessionCookie:
    LOGIN_PATH = "/grafana/login"
    CALLBACK_PATH = "/grafana/login/generic_oauth"

    path: str
    secure: bool

    def read(self, request: Request) -> str | None:
        return request.cookies.get(CookieName.PEPEUNIT_GRAFANA.value)

    def set(self, response: Response, token: str, max_age: int) -> None:
        response.set_cookie(
            CookieName.PEPEUNIT_GRAFANA.value,
            token,
            max_age=max_age,
            path=self.path,
            httponly=True,
            samesite="lax",
            secure=self.secure,
        )

    def delete(self, response: Response) -> None:
        response.delete_cookie(
            CookieName.PEPEUNIT_GRAFANA.value,
            path=self.path,
            httponly=True,
            samesite="lax",
            secure=self.secure,
        )
