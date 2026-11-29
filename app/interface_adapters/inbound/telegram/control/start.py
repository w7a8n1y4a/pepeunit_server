from aiogram import types
from aiogram.filters import Command, CommandObject
from aiogram.fsm.context import FSMContext
from aiogram.types import InlineKeyboardButton
from aiogram.utils.keyboard import InlineKeyboardBuilder

from app.interface_adapters.inbound.presenters.monospace_table import (
    MonospaceTable,
)
from app.interface_adapters.inbound.scope import UseCaseProvider
from app.interface_adapters.inbound.telegram.protocol import CommandNames
from app.interface_adapters.inbound.telegram.shared.commands import (
    TelegramCommandSet,
)
from app.interface_adapters.inbound.telegram.shared.menu import TelegramMenu
from app.interface_adapters.inbound.telegram.shared.presentation import (
    TelegramPresentation,
)
from app.interface_adapters.inbound.telegram.shared.routing import (
    TelegramRouter,
)
from app.use_cases.identity.authentication.telegram import (
    VerifyTelegramAccount,
)


class StartHelpBotRouter(TelegramRouter):
    COMMAND_TABLE_WIDTHS = [10, 38]

    def __init__(
        self,
        composition: UseCaseProvider,
        presentation: TelegramPresentation,
        menu: TelegramMenu,
    ) -> None:
        self.composition = composition
        super().__init__(presentation)
        self.menu = menu
        self.router.message(Command(CommandNames.START.value))(self.start)
        self.router.message(Command(CommandNames.HELP.value))(self.show_help)

    async def start(
        self,
        message: types.Message,
        state: FSMContext,
        command: CommandObject,
        telegram_commands: TelegramCommandSet,
    ) -> None:
        if not command.args:
            await self.show_help(message, state, telegram_commands)
            return
        await state.clear()
        if telegram_commands.is_blocked:
            await self.respond(message, "Your Pepeunit account is blocked.")
            return
        if telegram_commands.role is not None:
            await self.respond(
                message,
                "Telegram is already linked to this Pepeunit instance.",
            )
            return
        chat_id = self.chat_id(message)
        with self.composition.open(None, telegram=True) as scope:
            await scope.resolve(VerifyTelegramAccount).execute(
                str(chat_id), command.args
            )
        await self.menu.refresh(state, chat_id)
        await self.respond(
            message, "Telegram is linked to your Pepeunit account."
        )

    async def show_help(
        self,
        message: types.Message,
        state: FSMContext,
        telegram_commands: TelegramCommandSet,
    ) -> None:
        await state.clear()
        table = [["Command", "Description"]]
        table.extend(
            [f"/{command.command}", command.description]
            for command in telegram_commands.commands
        )
        body = MonospaceTable.render(table, lengths=self.COMMAND_TABLE_WIDTHS)
        if telegram_commands.is_blocked:
            body += "\nYour Pepeunit account is blocked."
        elif telegram_commands.role is None:
            body += (
                "\nOpen your Pepeunit profile to link your Telegram account."
            )
        builder = InlineKeyboardBuilder()
        builder.row(
            InlineKeyboardButton(
                text="Frontend", url=self.presentation.frontend
            ),
            InlineKeyboardButton(
                text="Documentation", url="https://pepeunit.com"
            ),
        )
        builder.button(text="Swagger", url=self.presentation.swagger)
        if self.presentation.configuration.get().pu_ff_grafana_integration_enable:
            builder.button(text="Grafana", url=self.presentation.grafana)
        await self.respond(
            message,
            f"Pepeunit {self.presentation.version}",
            builder.as_markup(),
            body=body,
        )
