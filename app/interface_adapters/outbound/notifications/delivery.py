import asyncio
import logging
import time
import uuid as uuid_pkg
from collections import deque
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, suppress

from aiogram import Bot
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
)
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.entities.notifications.notification import Notification
from app.interface_adapters.shared.notification_message import (
    NotificationMessageData,
)
from app.use_cases.notifications.shared.results import NotificationMessage
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class TelegramAlertQueue:
    """Sends telegram alerts at Telegram's own pace.

    A chat receives one message a second. The instance stays under its
    shared rate. Chats take turns, so one chat does not hold the rest.
    """

    def __init__(
        self,
        runtime: InstanceConfiguration,
        user_interval: float | None = None,
        instance_rate: int | None = None,
    ) -> None:
        self.runtime = runtime
        self.user_interval_override = user_interval
        self.instance_rate_override = instance_rate

        self._lines: dict[str, deque[str]] = {}
        self._turns: deque[str] = deque()
        self._chat_sent_at: dict[str, float] = {}
        self._instance_sent_at: float | None = None
        self._arrived = asyncio.Event()
        self.ready = asyncio.Event()

    @property
    def user_interval(self) -> float:
        if self.user_interval_override is not None:
            return self.user_interval_override
        return (
            self.runtime.get().pu_notification_telegram_user_interval_seconds
        )

    @property
    def instance_rate(self) -> int:
        if self.instance_rate_override is not None:
            return self.instance_rate_override
        return self.runtime.get().pu_notification_telegram_instance_rate

    def enqueue(self, chat_id: str, text: str) -> None:
        if not self.ready.is_set() or not text:
            return

        limit = self.runtime.get().pu_notification_telegram_alert_text_limit
        line = text[:limit]
        waiting = self._lines.get(chat_id)
        if waiting is None:
            waiting = deque()
            self._lines[chat_id] = waiting
            self._turns.append(chat_id)
        waiting.append(line)
        self._arrived.set()

    async def run(self, bot: Bot) -> None:
        self.ready.set()
        while True:
            chat_id, text = await self.wait_for_line()
            await self.send(bot, chat_id, text)
            self.mark_sent(chat_id, time.monotonic())

    async def send(self, bot: Bot, chat_id: str, text: str) -> None:
        while True:
            try:
                await bot.send_message(
                    chat_id=chat_id, text=text, parse_mode=None
                )
                return
            except TelegramRetryAfter as error:
                await asyncio.sleep(error.retry_after)
            except (TelegramBadRequest, TelegramForbiddenError) as error:
                if (
                    isinstance(error, TelegramForbiddenError)
                    or "chat not found" in error.message.casefold()
                ):
                    self.forget_chat(chat_id)
                logging.warning(
                    "Could not send Telegram alert to %s: %s", chat_id, error
                )
                return
            except TelegramAPIError as error:
                logging.warning(
                    "Could not send Telegram alert to %s: %s", chat_id, error
                )
                return

    def forget_chat(self, chat_id: str) -> None:
        """A missing chat will not appear, so the rest of its lines go too."""
        self._lines.pop(chat_id, None)
        with suppress(ValueError):
            self._turns.remove(chat_id)

    async def wait_for_line(self) -> tuple[str, str]:
        while True:
            now = time.monotonic()
            ready = self.ready_message(now)
            if ready is not None:
                return ready

            self._arrived.clear()
            now = time.monotonic()
            ready = self.ready_message(now)
            if ready is not None:
                return ready

            delay = self.seconds_until_next(now)
            if delay is None:
                await self._arrived.wait()
            elif delay > 0:
                with suppress(TimeoutError):
                    await asyncio.wait_for(self._arrived.wait(), delay)

    def ready_message(self, now: float) -> tuple[str, str] | None:
        """One line that both limits allow right now.

        The chat at the front either sends and goes to the back, or
        still has to wait and goes to the back without sending. An
        empty chat leaves the circle.
        """
        if not self._turns or not self.instance_can_send(now):
            return None

        looked_at = 0
        chatting = len(self._turns)
        while looked_at < chatting and self._turns:
            chat_id = self._turns[0]
            waiting = self._lines.get(chat_id)
            if not waiting:
                self._turns.popleft()
                self._lines.pop(chat_id, None)
                chatting -= 1
                continue
            if not self.chat_can_send(chat_id, now):
                self._turns.rotate(-1)
                looked_at += 1
                continue

            text = waiting.popleft()
            self._turns.rotate(-1)
            if not waiting:
                self._turns.pop()
                del self._lines[chat_id]
            return chat_id, text
        return None

    def seconds_until_next(self, now: float) -> float | None:
        """How long until some waiting chat and the instance may both send."""
        if not self._turns:
            return None
        chat_waits = [
            self.chat_wait(chat_id, now)
            for chat_id in self._turns
            if self._lines.get(chat_id)
        ]
        if not chat_waits:
            return None
        return max(self.instance_wait(now), min(chat_waits))

    def mark_sent(self, chat_id: str, now: float) -> None:
        self._chat_sent_at[chat_id] = now
        self._instance_sent_at = now

    def chat_can_send(self, chat_id: str, now: float) -> bool:
        return self.chat_wait(chat_id, now) == 0

    def instance_can_send(self, now: float) -> bool:
        return self.instance_wait(now) == 0

    def chat_wait(self, chat_id: str, now: float) -> float:
        sent_at = self._chat_sent_at.get(chat_id)
        if sent_at is None:
            return 0
        return max(0, sent_at + self.user_interval - now)

    def instance_wait(self, now: float) -> float:
        if self._instance_sent_at is None:
            return 0
        return max(0, self._instance_sent_at + self.instance_gap() - now)

    def instance_gap(self) -> float:
        return 1 / self.instance_rate


class RedisNotificationStream:
    STREAM_PREFIX = "notification_user:"

    EVENT = "data"
    INITIAL_STREAM_ID = "0-0"
    READ_COUNT = 20
    READ_BLOCK_MS = 5_000

    SOCKET_TIMEOUT_FLOOR = 20

    def __init__(
        self,
        runtime: InstanceConfiguration,
        open_stream: Callable[
            [float | None], AbstractAsyncContextManager[Redis]
        ],
    ) -> None:
        self.runtime = runtime
        self.open_stream = open_stream

    def stream_name(self, user_uuid: uuid_pkg.UUID) -> str:
        return f"{self.STREAM_PREFIX}{user_uuid}"

    async def publish(self, notifications: list[Notification]) -> None:
        async with self.open_stream(None) as redis:
            maxlen = self.runtime.get().pu_notification_stream_maxlen
            for notification in notifications:
                try:
                    body = NotificationMessageData.model_validate(
                        notification, from_attributes=True
                    ).model_dump_json()
                    await redis.xadd(
                        self.stream_name(notification.user_uuid),
                        {self.EVENT: body},
                        maxlen=maxlen,
                        approximate=True,
                    )
                except RedisError, TypeError, ValueError:
                    logging.exception(
                        "Failed to publish notification %s", notification.uuid
                    )

    async def subscribe(
        self, user_uuid: uuid_pkg.UUID
    ) -> AsyncGenerator[NotificationMessage | None]:
        timeout = max(
            self.runtime.get().pu_instance_http_timeout,
            self.SOCKET_TIMEOUT_FLOOR,
        )
        async with self.open_stream(timeout) as redis:
            stream = self.stream_name(user_uuid)
            latest = await redis.xrevrange(stream, count=1)
            last_id = latest[0][0] if latest else self.INITIAL_STREAM_ID
            yield None
            while True:
                response = await redis.xread(
                    {stream: last_id},
                    count=self.READ_COUNT,
                    block=self.READ_BLOCK_MS,
                )
                if not response:
                    yield None
                    continue
                for _, messages in response:
                    for message_id, fields in messages:
                        last_id = message_id
                        document = NotificationMessageData.model_validate_json(
                            fields[self.EVENT]
                        )
                        yield NotificationMessage(**document.model_dump())
