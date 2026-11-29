import asyncio

from aiogram import types
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext

from app.interface_adapters.inbound.http.schemas.instances.metrics import (
    BaseMetricsRead,
)
from app.interface_adapters.inbound.presenters.monospace_table import (
    MonospaceTable,
)
from app.interface_adapters.inbound.scope import UseCaseProvider
from app.interface_adapters.inbound.telegram.protocol import CommandNames
from app.interface_adapters.inbound.telegram.shared.commands import (
    TelegramCommandSet,
)
from app.interface_adapters.inbound.telegram.shared.presentation import (
    TelegramPresentation,
)
from app.interface_adapters.inbound.telegram.shared.routing import (
    TelegramRouter,
)
from app.use_cases.instances.monitoring.metrics import ReadInstanceMetrics


class InfoBotRouter(TelegramRouter):
    def __init__(
        self, composition: UseCaseProvider, presentation: TelegramPresentation
    ) -> None:
        self.composition = composition
        super().__init__(presentation)
        self.router.message(Command(CommandNames.INFO.value))(
            self.show_metrics
        )

    def get_metrics(self, chat_id: str | None) -> BaseMetricsRead:
        with self.composition.open(chat_id, telegram=True) as scope:
            return scope.resolve(ReadInstanceMetrics).execute(
                public_only=chat_id is None
            )

    async def show_metrics(
        self,
        message: types.Message,
        state: FSMContext,
        telegram_commands: TelegramCommandSet,
    ) -> None:
        await state.clear()
        chat_id = (
            str(self.chat_id(message))
            if telegram_commands.role is not None
            else None
        )
        metrics = await asyncio.to_thread(self.get_metrics, chat_id)
        table = [
            ["Type", "Count"],
            ["User", metrics.user_count],
            ["Repo", metrics.repo_count],
            ["Unit", metrics.unit_count],
            ["UnitIO", metrics.unit_io_count],
            ["Link", metrics.link_count],
        ]
        await self.respond(
            message, "Instance metrics", body=MonospaceTable.render(table)
        )
