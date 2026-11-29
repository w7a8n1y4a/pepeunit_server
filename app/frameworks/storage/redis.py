import json
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import asdict

from redis import Redis as SyncRedis
from redis.asyncio import Redis, from_url
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from app.frameworks.settings.environment import runtime, settings
from app.interface_adapters.outbound.mqtt.events import MessageProcessorStream
from app.use_cases.identity.authentication.claims import OneTimeKey
from app.use_cases.identity.ports.one_time_values import (
    GrafanaTicket,
    OneTimeValues,
)


@asynccontextmanager
async def get_redis_session(
    socket_timeout: float | None = None,
) -> AsyncIterator[Redis]:
    timeout = runtime.get().pu_instance_http_timeout
    if socket_timeout is not None:
        timeout = socket_timeout
    async with from_url(
        settings.pu_redis_url,
        encoding="utf-8",
        decode_responses=True,
        socket_connect_timeout=runtime.get().pu_instance_http_connect_timeout,
        socket_timeout=timeout,
    ) as session:
        yield session


class RedisMessageProcessorNotifier:
    def reload(self) -> None:
        try:
            row = runtime.get()
            with SyncRedis.from_url(
                settings.pu_redis_url,
                socket_connect_timeout=row.pu_instance_http_connect_timeout,
                socket_timeout=row.pu_instance_http_timeout,
            ) as redis:
                redis.xadd(
                    MessageProcessorStream.NAME.value,
                    {MessageProcessorStream.RELOAD.value: 1},
                )
        except RedisError, RuntimeError, SQLAlchemyError:
            logging.exception("Failed to notify MessageProcessor")


class RedisOneTimeValues:
    async def put(self, key: str, value: str, ttl: int) -> None:
        async with get_redis_session() as redis:
            await redis.set(key, value, ex=ttl)

    async def get(self, key: str) -> str | None:
        async with get_redis_session() as redis:
            return await redis.get(key)

    async def take(self, key: str) -> str | None:
        async with get_redis_session() as redis:
            return await redis.getdel(key)


class RedisGrafanaTickets:
    def __init__(self, values: OneTimeValues) -> None:
        self.values = values

    async def store(self, key: str, ticket: GrafanaTicket, ttl: int) -> None:
        await self.values.put(
            f"{OneTimeKey.GRAFANA_TICKET}:{key}",
            json.dumps(asdict(ticket)),
            ttl,
        )

    async def redeem(self, key: str) -> GrafanaTicket | None:
        raw = await self.values.take(f"{OneTimeKey.GRAFANA_TICKET}:{key}")
        return GrafanaTicket(**json.loads(raw)) if raw else None
