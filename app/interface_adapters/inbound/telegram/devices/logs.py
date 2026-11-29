from aiogram.utils.keyboard import InlineKeyboardBuilder

from app.entities.telemetry.enums import LogLevel
from app.interface_adapters.inbound.scope import UseCaseProvider
from app.interface_adapters.inbound.telegram.protocol import EntityNames
from app.interface_adapters.inbound.telegram.shared.presentation import (
    TelegramPresentation,
)
from app.interface_adapters.inbound.telegram.shared.views import (
    BaseBotFilters,
    BaseBotRouter,
    BotPage,
)
from app.use_cases.devices.units.history import ListUnitLogs
from app.use_cases.devices.units.management import ReadUnit
from app.use_cases.shared.queries.filters import UnitLogQuery
from app.use_cases.telemetry.logs.records import UnitLog


class UnitLogBotRouter(BaseBotRouter[UnitLog]):
    MAX_PREVIEW_LENGTH = 120

    def __init__(
        self, composition: UseCaseProvider, presentation: TelegramPresentation
    ) -> None:
        self.composition = composition
        super().__init__(presentation, EntityNames.UNIT_LOG, from_unit=True)

    def load_page(
        self, filters: BaseBotFilters, chat_id: str
    ) -> BotPage[UnitLog]:
        with self.composition.open(chat_id, telegram=True) as scope:
            unit = scope.resolve(ReadUnit).execute(filters.unit_uuid)
            count, logs = scope.resolve(ListUnitLogs).execute(
                UnitLogQuery(
                    offset=filters.offset(self.page_size),
                    limit=self.page_size,
                    level=filters.log_levels,
                    uuid=unit.uuid,
                )
            )
        body = "\n".join(
            f"{log.create_datetime:%Y-%m-%d %H:%M:%S} {log.level.value} {self.shorten(' '.join(log.text.splitlines()), self.MAX_PREVIEW_LENGTH)}"
            for log in reversed(logs)
        )
        return BotPage(
            count,
            logs,
            f"Unit logs · {self.header_name_limit(unit.name)}",
            body,
        )

    def build_list_keyboard(
        self, _items: list[UnitLog], filters: BaseBotFilters
    ) -> InlineKeyboardBuilder:
        builder = InlineKeyboardBuilder()
        self.add_choices(builder, LogLevel, filters.log_levels)
        return builder
