from datetime import timedelta
from typing import Self

from aiogram import Bot, Dispatcher
from aiogram.fsm.storage.base import (
    BaseEventIsolation,
    BaseStorage,
    DefaultKeyBuilder,
)
from aiogram.fsm.storage.redis import RedisStorage

from app.interface_adapters.inbound.scope import UseCaseProvider
from app.interface_adapters.inbound.telegram.control.metrics import (
    InfoBotRouter,
)
from app.interface_adapters.inbound.telegram.control.operations import (
    ControlBotRouter,
)
from app.interface_adapters.inbound.telegram.control.start import (
    StartHelpBotRouter,
)
from app.interface_adapters.inbound.telegram.dashboards.routes import (
    DashboardBotRouter,
)
from app.interface_adapters.inbound.telegram.devices.io import UnitIOBotRouter
from app.interface_adapters.inbound.telegram.devices.logs import (
    UnitLogBotRouter,
)
from app.interface_adapters.inbound.telegram.devices.units import UnitBotRouter
from app.interface_adapters.inbound.telegram.federation.routes import (
    PeerBotRouter,
)
from app.interface_adapters.inbound.telegram.notifications.routes import (
    NotificationBotRouter,
)
from app.interface_adapters.inbound.telegram.repositories.routes import (
    RepoBotRouter,
)
from app.interface_adapters.inbound.telegram.shared.errors import (
    ErrorBotRouter,
)
from app.interface_adapters.inbound.telegram.shared.menu import TelegramMenu
from app.interface_adapters.inbound.telegram.shared.presentation import (
    TelegramPresentation,
)
from app.interface_adapters.inbound.telegram.shared.routing import (
    PrivateBotRouter,
)


class TelegramDispatcher(Dispatcher):
    VIEW_TTL = timedelta(days=7)

    def __init__(
        self,
        composition: UseCaseProvider,
        bot: Bot,
        presentation: TelegramPresentation,
        storage: BaseStorage,
        events_isolation: BaseEventIsolation,
    ) -> None:
        super().__init__(storage=storage, events_isolation=events_isolation)
        self.menu = TelegramMenu(
            composition, bot, self.fsm, presentation.configuration
        )
        private = PrivateBotRouter(presentation).router
        private.message.middleware(self.menu)
        private.callback_query.middleware(self.menu)
        private.include_routers(
            StartHelpBotRouter(composition, presentation, self.menu).router,
            InfoBotRouter(composition, presentation).router,
            ControlBotRouter(composition, presentation).router,
            RepoBotRouter(composition, presentation).router,
            UnitBotRouter(composition, presentation).router,
            UnitIOBotRouter(composition, presentation).router,
            UnitLogBotRouter(composition, presentation).router,
            PeerBotRouter(composition, presentation).router,
            NotificationBotRouter(composition, presentation).router,
            DashboardBotRouter(composition, presentation).router,
            ErrorBotRouter(presentation).router,
        )
        self.include_router(private)

    @classmethod
    def with_redis(
        cls,
        composition: UseCaseProvider,
        bot: Bot,
        presentation: TelegramPresentation,
        url: str,
    ) -> Self:
        storage = RedisStorage.from_url(
            url,
            key_builder=DefaultKeyBuilder(with_bot_id=True, with_destiny=True),
            state_ttl=cls.VIEW_TTL,
            data_ttl=cls.VIEW_TTL,
        )
        return cls(
            composition, bot, presentation, storage, storage.create_isolation()
        )
