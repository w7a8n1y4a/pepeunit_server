import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import asdict, replace
from typing import Any

from aiogram import BaseMiddleware, Bot, types
from aiogram.exceptions import TelegramAPIError
from aiogram.fsm.context import FSMContext
from aiogram.fsm.middleware import FSMContextMiddleware
from aiogram.types import (
    BotCommand,
    BotCommandScopeAllPrivateChats,
    BotCommandScopeChat,
)
from fastapi import BackgroundTasks, Request
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from app.interface_adapters.inbound.scope import UseCaseProvider
from app.interface_adapters.inbound.telegram.protocol import TelegramStateKey
from app.interface_adapters.inbound.telegram.shared.commands import (
    TelegramCommandPresenter,
    TelegramCommandSet,
)
from app.interface_adapters.inbound.telegram.shared.routing import (
    TelegramRouter,
)
from app.use_cases.identity.telegram.commands import (
    ReadTelegramMenu,
    TelegramMenuAccess,
)
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class TelegramMenu(BaseMiddleware):
    def __init__(
        self,
        composition: UseCaseProvider,
        bot: Bot,
        fsm: FSMContextMiddleware,
        configuration: InstanceConfiguration,
    ) -> None:
        self.composition = composition
        self.configuration = configuration
        self.bot = bot
        self.fsm = fsm

    async def __call__(
        self,
        handler: Callable[
            [types.TelegramObject, dict[str, Any]], Awaitable[Any]
        ],
        event: types.Message | types.CallbackQuery,
        data: dict[str, Any],
    ) -> Any:
        if not self.configuration.get().pu_ff_telegram_bot_enable:
            return None
        data.update(
            telegram_commands=await self.refresh(
                data["state"], TelegramRouter.chat_id(event)
            )
        )
        return await handler(event, data)

    def load_commands(self, chat_id: int) -> TelegramCommandSet:
        with self.composition.open() as scope:
            access = scope.resolve(ReadTelegramMenu).execute(chat_id)
        return TelegramCommandPresenter.render(access)

    async def refresh(
        self, state: FSMContext, chat_id: int
    ) -> TelegramCommandSet:
        commands = await asyncio.to_thread(self.load_commands, chat_id)
        cache = FSMContext(
            state.storage, replace(state.key, destiny=TelegramStateKey.MENU)
        )
        payload = asdict(commands)
        if payload == await cache.get_data():
            return commands
        try:
            updated = await self.bot.set_my_commands(
                [
                    BotCommand(**asdict(command))
                    for command in commands.commands
                ],
                scope=BotCommandScopeChat(chat_id=chat_id),
            )
        except TelegramAPIError as error:
            logging.warning(
                "Telegram command menu update failed for %s: %s",
                chat_id,
                error,
            )
            return commands
        if updated:
            await cache.set_data(payload)
        return commands

    async def set_default_commands(self) -> None:
        defaults = TelegramCommandPresenter.render(TelegramMenuAccess())
        try:
            await self.bot.set_my_commands(
                [
                    BotCommand(**asdict(command))
                    for command in defaults.commands
                ],
                scope=BotCommandScopeAllPrivateChats(),
            )
        except TelegramAPIError as error:
            logging.warning(
                "Telegram default command menu update failed: %s", error
            )

    @staticmethod
    def schedule_refresh(
        request: Request, tasks: BackgroundTasks, chat_id: int | None
    ) -> None:
        menu = getattr(request.app.state, "telegram_menu", None)
        if menu is not None and chat_id:
            tasks.add_task(menu.refresh_chat, chat_id)

    async def refresh_chat(self, chat_id: int) -> None:
        try:
            if not self.configuration.get().pu_ff_telegram_bot_enable:
                return
            state = self.fsm.get_context(
                bot=self.bot, chat_id=chat_id, user_id=chat_id
            )
            async with self.fsm.events_isolation.lock(key=state.key):
                await self.refresh(state, chat_id)
        except RedisError, SQLAlchemyError:
            logging.exception(
                "Could not refresh the Telegram menu for %s", chat_id
            )
