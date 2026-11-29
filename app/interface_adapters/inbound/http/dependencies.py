from collections.abc import Iterator
from typing import Annotated

from fastapi import Depends, Request
from fastapi.security import APIKeyHeader

from app.interface_adapters.inbound.http.sessions import GrafanaSessionCookie
from app.interface_adapters.inbound.scope import UseCaseProvider, UseCases
from app.use_cases.shared.ports.configuration import InstanceConfiguration


def token_depends(
    token: Annotated[
        str | None,
        Depends(APIKeyHeader(name="x-auth-token", auto_error=False)),
    ] = None,
) -> str | None:
    return token


def request_use_cases(
    request: Request,
    token: Annotated[str | None, Depends(token_depends)],
) -> Iterator[UseCases]:
    provider: UseCaseProvider = request.app.state.use_cases
    cookie: GrafanaSessionCookie | None = getattr(
        request.app.state, "grafana_session_cookie", None
    )
    if cookie is not None and request.url.path == cookie.path:
        token = cookie.read(request)
    with provider.open(token) as scope:
        yield scope


def instance_configuration(request: Request) -> InstanceConfiguration:
    return request.app.state.instance_configuration


class HttpUseCase[Operation]:
    def __init__(self, operation: type[Operation]) -> None:
        self.operation = operation

    def __call__(
        self,
        scope: Annotated[
            UseCases, Depends(request_use_cases, scope="function")
        ],
    ) -> Operation:
        return scope.resolve(self.operation)
