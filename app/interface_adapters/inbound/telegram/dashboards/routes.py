from aiogram.types import InlineKeyboardButton
from aiogram.utils.keyboard import InlineKeyboardBuilder

from app.entities.dashboards.dashboard import Dashboard
from app.interface_adapters.inbound.scope import UseCaseProvider
from app.interface_adapters.inbound.telegram.protocol import (
    CommandNames,
    EntityNames,
    FrontendEntityPath,
)
from app.interface_adapters.inbound.telegram.shared.presentation import (
    TelegramPresentation,
)
from app.interface_adapters.inbound.telegram.shared.views import (
    BaseBotFilters,
    BaseBotRouter,
    BotPage,
    DashboardStates,
)
from app.use_cases.dashboards.management.dashboards import ListDashboards
from app.use_cases.shared.queries.filters import DashboardQuery


class DashboardBotRouter(BaseBotRouter[Dashboard]):
    def __init__(
        self, composition: UseCaseProvider, presentation: TelegramPresentation
    ) -> None:
        self.composition = composition
        super().__init__(
            presentation,
            EntityNames.DASHBOARD,
            CommandNames.DASHBOARD,
            search_state=DashboardStates.waiting_for_search,
        )

    def load_page(
        self, filters: BaseBotFilters, chat_id: str
    ) -> BotPage[Dashboard]:
        with self.composition.open(chat_id, telegram=True) as scope:
            count, dashboards = scope.resolve(ListDashboards).execute(
                DashboardQuery(
                    offset=filters.offset(self.page_size),
                    limit=self.page_size,
                    search_string=filters.search_string,
                )
            )
        return BotPage(count, dashboards, "Dashboards")

    def build_list_keyboard(
        self, items: list[Dashboard], filters: BaseBotFilters
    ) -> InlineKeyboardBuilder:
        builder = InlineKeyboardBuilder()
        self.add_search(builder, filters)
        for dashboard in items:
            builder.row(
                InlineKeyboardButton(
                    text=self.header_name_limit(dashboard.name),
                    url=self.browser_url(
                        FrontendEntityPath.DASHBOARD, dashboard.uuid
                    ),
                )
            )
        return builder
