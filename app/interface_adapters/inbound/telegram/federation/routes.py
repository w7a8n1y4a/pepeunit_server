import asyncio
import uuid as uuid_pkg
from urllib.parse import urlsplit

from aiogram import F, types
from aiogram.fsm.context import FSMContext
from aiogram.types import InlineKeyboardButton
from aiogram.utils.keyboard import InlineKeyboardBuilder
from pydantic import ValidationError

from app.entities.federation.peer import Peer
from app.entities.identity.enums import UserRole
from app.interface_adapters.inbound.presenters.monospace_table import (
    MonospaceTable,
)
from app.interface_adapters.inbound.presenters.telemetry_display import (
    TimestampDisplay,
)
from app.interface_adapters.inbound.scope import UseCaseProvider
from app.interface_adapters.inbound.telegram.protocol import (
    CommandNames,
    DecreesNames,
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
from app.interface_adapters.shared.federation import (
    CurrentInstanceSchemaV1,
)
from app.use_cases.federation.collection.scan import SchedulePeerScan
from app.use_cases.federation.peers.management import ListPeers, ReadPeer
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.queries.filters import PeerQuery


class PeerBotRouter(BaseBotRouter[Peer]):
    def __init__(
        self, composition: UseCaseProvider, presentation: TelegramPresentation
    ) -> None:
        self.composition = composition
        super().__init__(presentation, EntityNames.PEER, CommandNames.PEERS)
        self.router.callback_query(
            F.data.startswith(self.callback_prefix(TelegramCallback.ITEM))
        )(self.handle_entity_click)
        self.router.callback_query(
            F.data.startswith(self.callback_prefix(TelegramCallback.ACTION))
        )(self.handle_entity_decrees)

    def load_page(
        self, filters: BaseBotFilters, chat_id: str
    ) -> BotPage[Peer]:
        with self.composition.open(chat_id, telegram=True) as scope:
            count, peers = scope.resolve(ListPeers).execute(
                PeerQuery(
                    offset=filters.offset(self.page_size), limit=self.page_size
                )
            )
        return BotPage(count, peers, "Peers")

    def build_list_keyboard(
        self, items: list[Peer], filters: BaseBotFilters
    ) -> InlineKeyboardBuilder:
        builder = InlineKeyboardBuilder()
        for peer in items:
            name = self.header_name_limit(urlsplit(peer.url).netloc)
            builder.row(
                self.item_button(
                    f"{peer.trust_status} · {name}", peer.uuid, filters.page
                )
            )
        return builder

    def get_details(
        self, peer_uuid: uuid_pkg.UUID, chat_id: str
    ) -> tuple[Peer, bool]:
        with self.composition.open(chat_id, telegram=True) as scope:
            peer = scope.resolve(ReadPeer).execute(peer_uuid)
            access = scope.resolve(RequestIdentity)
            can_scan = (
                self.presentation.configuration.get().pu_ff_federation_enable
                and access.authorization.role_is_allowed(
                    access.current_agent.role, (UserRole.ADMIN,)
                )
            )
            return (peer, can_scan)

    async def handle_entity_click(
        self, callback: types.CallbackQuery, state: FSMContext
    ) -> None:
        peer_uuid, page = self.item_selection(callback)
        peer, can_scan = await asyncio.to_thread(
            self.get_details, peer_uuid, str(self.chat_id(callback))
        )
        filters = await self.detail_filters(
            state, callback.message.message_id, page
        )
        builder = InlineKeyboardBuilder()
        if can_scan:
            builder.row(
                InlineKeyboardButton(
                    text="↻ Scan peer",
                    callback_data=self.callback_data(
                        TelegramCallback.ACTION, DecreesNames.SCAN, peer.uuid
                    ),
                )
            )
        builder.row(*self.detail_buttons(peer.uuid, filters.page))
        await self.show_detail(
            callback,
            state,
            filters,
            urlsplit(peer.url).netloc,
            builder,
            body=MonospaceTable.render(
                self.details_table(peer), "Peer", lengths=[15, 38]
            ),
        )

    async def handle_entity_decrees(
        self, callback: types.CallbackQuery
    ) -> None:
        action, peer_id = callback.data.removeprefix(
            self.callback_prefix(TelegramCallback.ACTION)
        ).rsplit(self.CALLBACK_SEPARATOR, 1)
        if action != DecreesNames.SCAN:
            await self.expired_button(callback)
            return
        peer_uuid = uuid_pkg.UUID(peer_id)
        with self.composition.open(
            str(self.chat_id(callback)), telegram=True
        ) as scope:
            task = scope.resolve(SchedulePeerScan).execute(peer_uuid)
        await self.answer_callback(
            callback, f"Peer scan scheduled. Task {task.uuid}"
        )

    @staticmethod
    def details_table(peer: Peer) -> list[list[str | int | None]]:
        table = [
            ["Trust", peer.trust_status],
            ["Collection", peer.last_collection_status],
            [
                "Last ping (ms)",
                round(peer.last_ping) if peer.last_ping is not None else None,
            ],
            [
                "Last success",
                TimestampDisplay.format_datetime(peer.last_success_datetime),
            ],
        ]
        if peer.last_collection_error:
            table.append(["Error", peer.last_collection_error])
        if not peer.state:
            return table
        try:
            current = CurrentInstanceSchemaV1.model_validate(peer.state)
        except ValidationError:
            return table
        table.extend(
            [
                ["Version", current.version],
                ["Units", current.metrics.unit_count],
            ]
        )
        if current.contacts.email:
            table.append(["Email", current.contacts.email])
        if current.contacts.telegram:
            table.append(["Telegram", current.contacts.telegram])
        return table
