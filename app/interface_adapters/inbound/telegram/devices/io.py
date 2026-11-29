import asyncio
import json
import uuid as uuid_pkg

from aiogram import F, types
from aiogram.fsm.context import FSMContext
from aiogram.utils.keyboard import InlineKeyboardBuilder

from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.devices.unit_io import UnitIO
from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.identifiers import JsonPayload
from app.interface_adapters.inbound.presenters.monospace_table import (
    MonospaceTable,
)
from app.interface_adapters.inbound.presenters.telemetry_display import (
    TimestampDisplay,
)
from app.interface_adapters.inbound.scope import UseCaseProvider
from app.interface_adapters.inbound.telegram.protocol import (
    EntityNames,
    FrontendEntityPath,
    TelegramCallback,
)
from app.interface_adapters.inbound.telegram.shared.presentation import (
    TelegramPresentation,
)
from app.interface_adapters.inbound.telegram.shared.views import (
    BaseBotFilters,
    BaseBotRouter,
    BotPage,
    UnitIOStates,
)
from app.use_cases.devices.io.management import ListUnitIOs, ReadUnitIO
from app.use_cases.devices.units.management import ReadUnit
from app.use_cases.shared.errors import CustomJSONDecodeError
from app.use_cases.shared.queries.filters import UnitIOQuery
from app.use_cases.shared.validation.values import is_valid_json


class UnitIOBotRouter(BaseBotRouter[UnitIO]):
    def __init__(
        self, composition: UseCaseProvider, presentation: TelegramPresentation
    ) -> None:
        self.composition = composition
        super().__init__(
            presentation,
            EntityNames.UNIT_IO,
            search_state=UnitIOStates.waiting_for_search,
            from_unit=True,
        )
        self.router.callback_query(
            F.data.startswith(self.callback_prefix(TelegramCallback.ITEM))
        )(self.handle_entity_click)

    def load_page(
        self, filters: BaseBotFilters, chat_id: str
    ) -> BotPage[UnitIO]:
        with self.composition.open(chat_id, telegram=True) as scope:
            unit = scope.resolve(ReadUnit).execute(filters.unit_uuid)
            count, unit_ios = scope.resolve(ListUnitIOs).execute(
                UnitIOQuery(
                    offset=filters.offset(self.page_size),
                    limit=self.page_size,
                    visibility_level=filters.visibility_levels,
                    type=filters.unit_types,
                    search_string=filters.search_string,
                    unit_uuid=unit.uuid,
                )
            )
        return BotPage(
            count, unit_ios, f"Unit IO · {self.header_name_limit(unit.name)}"
        )

    def build_list_keyboard(
        self, items: list[UnitIO], filters: BaseBotFilters
    ) -> InlineKeyboardBuilder:
        builder = InlineKeyboardBuilder()
        self.add_search(builder, filters)
        self.add_choices(builder, UnitIOTypeEnum, filters.unit_types)
        self.add_choices(builder, VisibilityLevel, filters.visibility_levels)
        for unit_io in items:
            name = self.header_name_limit(unit_io.topic_name)
            builder.row(
                self.item_button(
                    f"{name} · {unit_io.type} · {unit_io.visibility_level}",
                    unit_io.uuid,
                    filters.page,
                )
            )
        return builder

    def get_unit_io(self, unit_io_uuid: uuid_pkg.UUID, chat_id: str) -> UnitIO:
        with self.composition.open(chat_id, telegram=True) as scope:
            return scope.resolve(ReadUnitIO).execute(unit_io_uuid)

    async def handle_entity_click(
        self, callback: types.CallbackQuery, state: FSMContext
    ) -> None:
        unit_io_uuid, page = self.item_selection(callback)
        unit_io = await asyncio.to_thread(
            self.get_unit_io, unit_io_uuid, str(self.chat_id(callback))
        )
        filters = await self.detail_filters(
            state, callback.message.message_id, page, unit_io.unit_uuid
        )
        table = [
            ["Type", unit_io.type],
            ["Visibility", unit_io.visibility_level],
            [
                "Last update",
                TimestampDisplay.format_datetime(unit_io.last_update_datetime),
            ],
        ]
        if unit_io.type == UnitIOTypeEnum.INPUT:
            table.append(["Rewritable", unit_io.is_rewritable_input])
        if unit_io.last_message_error:
            table.append(["Last error", unit_io.last_message_error])
        body = MonospaceTable.render(table, "Unit IO", lengths=[15, 38])
        if unit_io.state is not None:
            body += f"\nState\n{self.state_text(unit_io.state)}"
        builder = InlineKeyboardBuilder()
        builder.row(
            *self.detail_buttons(
                unit_io.uuid,
                filters.page,
                self.browser_url(FrontendEntityPath.UNIT_IO, unit_io.uuid),
            )
        )
        await self.show_detail(
            callback,
            state,
            filters,
            self.header_name_limit(unit_io.topic_name),
            builder,
            body=body,
        )

    @staticmethod
    def state_text(state: str) -> str:
        try:
            return json.dumps(
                is_valid_json(state, JsonPayload.UNIT_IO_STATE),
                ensure_ascii=False,
                indent=2,
            )
        except CustomJSONDecodeError:
            return state
