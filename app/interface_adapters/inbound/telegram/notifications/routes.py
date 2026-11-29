import asyncio
import uuid as uuid_pkg

from aiogram import F, types
from aiogram.fsm.context import FSMContext
from aiogram.types import BufferedInputFile, InlineKeyboardButton
from aiogram.utils.keyboard import InlineKeyboardBuilder

from app.entities.notifications.enums import NotificationType
from app.entities.notifications.notification import Notification
from app.interface_adapters.inbound.scope import UseCaseProvider
from app.interface_adapters.inbound.telegram.protocol import (
    CommandNames,
    EntityNames,
    TelegramCallback,
)
from app.interface_adapters.inbound.telegram.shared.presentation import (
    TelegramPresentation,
)
from app.interface_adapters.inbound.telegram.shared.views import (
    BaseBotFilters,
    BaseBotRouter,
    BotPage,
)
from app.use_cases.notifications.inbox.messages import (
    ListNotifications,
    MarkNotificationRead,
)
from app.use_cases.shared.queries.filters import NotificationQuery


class NotificationBotRouter(BaseBotRouter[Notification]):
    MAX_BUTTON_LENGTH = 64
    LOG_FILENAME = "alert.log"

    def __init__(
        self, composition: UseCaseProvider, presentation: TelegramPresentation
    ) -> None:
        self.composition = composition
        super().__init__(
            presentation, EntityNames.NOTIFICATION, CommandNames.ALERTS
        )
        self.router.callback_query(
            F.data.startswith(self.callback_prefix(TelegramCallback.ITEM))
        )(self.handle_entity_click)
        self.router.callback_query(
            F.data.startswith(self.callback_prefix(TelegramCallback.LOG))
        )(self.handle_log_click)

    def load_page(
        self, filters: BaseBotFilters, chat_id: str
    ) -> BotPage[Notification]:
        with self.composition.open(chat_id, telegram=True) as scope:
            count, notifications = scope.resolve(ListNotifications).execute(
                NotificationQuery(
                    offset=filters.offset(self.page_size),
                    limit=self.page_size,
                    type=filters.notification_types,
                )
            )
        return BotPage(count, notifications, "Alerts")

    def build_list_keyboard(
        self, items: list[Notification], filters: BaseBotFilters
    ) -> InlineKeyboardBuilder:
        builder = InlineKeyboardBuilder()
        self.add_choices(builder, NotificationType, filters.notification_types)
        for notification in items:
            label = notification.small_text or notification.type
            if not notification.is_read:
                label = f"• {label}"
            builder.row(
                self.item_button(
                    self.shorten(label, self.MAX_BUTTON_LENGTH),
                    notification.uuid,
                    filters.page,
                )
            )
        return builder

    def read_notification(
        self, notification_uuid: uuid_pkg.UUID, chat_id: str
    ) -> Notification:
        with self.composition.open(chat_id, telegram=True) as scope:
            return scope.resolve(MarkNotificationRead).execute(
                notification_uuid
            )

    async def handle_entity_click(
        self, callback: types.CallbackQuery, state: FSMContext
    ) -> None:
        notification_uuid, page = self.item_selection(callback)
        notification = await asyncio.to_thread(
            self.read_notification,
            notification_uuid,
            str(self.chat_id(callback)),
        )
        filters = await self.detail_filters(
            state, callback.message.message_id, page
        )
        builder = InlineKeyboardBuilder()
        if notification.big_text:
            builder.row(
                InlineKeyboardButton(
                    text="Full log",
                    callback_data=self.callback_data(
                        TelegramCallback.LOG, notification.uuid, filters.page
                    ),
                )
            )
        builder.button(
            text="← Back",
            callback_data=self.callback_data(TelegramCallback.BACK),
        )
        await self.show_detail(
            callback,
            state,
            filters,
            f"Alert · {notification.type}",
            builder,
            body=notification.table_text or "",
            body_limit=self.presentation.configuration.get().pu_notification_telegram_alert_text_limit,
        )

    async def handle_log_click(
        self, callback: types.CallbackQuery, state: FSMContext
    ) -> None:
        notification_uuid, page = self.item_selection(callback)
        notification = await asyncio.to_thread(
            self.read_notification,
            notification_uuid,
            str(self.chat_id(callback)),
        )
        log = notification.big_text
        if not log:
            await self.answer_callback(
                callback, "This alert has no additional log."
            )
            return
        title = f"Alert log · {notification.type}"
        limit = min(
            self.presentation.configuration.get().pu_notification_telegram_alert_text_limit,
            self.body_budget(title),
        )
        if self.text_length(log) > limit:
            document = BufferedInputFile(
                log.encode(), filename=self.LOG_FILENAME
            )
            await callback.bot.send_document(
                chat_id=self.chat_id(callback), document=document
            )
            await self.answer_callback(callback)
            return
        filters = await self.detail_filters(
            state, callback.message.message_id, page
        )
        builder = InlineKeyboardBuilder()
        builder.row(
            self.item_button(
                "← Back to alert", notification.uuid, filters.page
            )
        )
        await self.show_detail(
            callback, state, filters, title, builder, body=log
        )
