from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import aclosing

from starlette.requests import Request

from app.interface_adapters.inbound.http.schemas.notifications.notification import (
    NotificationRead,
)
from app.use_cases.notifications.shared.results import NotificationMessage


class NotificationEventStream:
    @staticmethod
    async def render(
        request: Request,
        entries: AsyncGenerator[NotificationMessage | None],
    ) -> AsyncIterator[str]:
        async with aclosing(entries):
            await anext(entries, None)
            yield ": connected\n\n"
            async for entry in entries:
                if await request.is_disconnected():
                    return
                if entry is None:
                    yield ": ping\n\n"
                    continue
                data = NotificationRead.model_validate(
                    entry, from_attributes=True
                ).model_dump_json()
                yield f"data: {data}\n\n"
