import asyncio
import uuid as uuid_pkg
from urllib.parse import urlsplit

from aiogram import F, types
from aiogram.fsm.context import FSMContext
from aiogram.utils.keyboard import InlineKeyboardBuilder

from app.entities.repositories.enums import CredentialStatus, RepoType
from app.entities.repositories.repository import Repo
from app.entities.shared.identifiers import UuidEntity
from app.interface_adapters.inbound.presenters.monospace_table import (
    MonospaceTable,
)
from app.interface_adapters.inbound.presenters.telemetry_display import (
    MemoryDisplay,
    TimestampDisplay,
)
from app.interface_adapters.inbound.scope import UseCaseProvider
from app.interface_adapters.inbound.telegram.protocol import (
    CommandNames,
    DecreesNames,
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
    RepoStates,
)
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.repositories.catalog.queries import (
    ListRepositories,
    ReadRepository,
)
from app.use_cases.repositories.credentials.management import (
    ReadRepositoryCredentials,
)
from app.use_cases.repositories.synchronization.scheduling import (
    ScheduleRepositorySync,
)
from app.use_cases.shared.errors import NoAccessError
from app.use_cases.shared.queries.filters import RepoQuery
from app.use_cases.shared.validation.values import is_valid_uuid


class RepoBotRouter(BaseBotRouter[Repo]):
    def __init__(
        self, composition: UseCaseProvider, presentation: TelegramPresentation
    ) -> None:
        self.composition = composition
        super().__init__(
            presentation,
            EntityNames.REPO,
            CommandNames.REPO,
            search_state=RepoStates.waiting_for_search,
        )
        self.router.callback_query(
            F.data.startswith(self.callback_prefix(TelegramCallback.ITEM))
        )(self.handle_entity_click)
        self.router.callback_query(
            F.data.startswith(self.callback_prefix(TelegramCallback.ACTION))
        )(self.handle_entity_decrees)

    def load_page(
        self, filters: BaseBotFilters, chat_id: str
    ) -> BotPage[Repo]:
        with self.composition.open(chat_id, telegram=True) as scope:
            if not filters.repository_types:
                return BotPage(0, [], "Repositories")
            count, rows = scope.resolve(ListRepositories).execute(
                RepoQuery(
                    offset=filters.offset(self.page_size),
                    limit=self.page_size,
                    is_public_repository=filters.is_public_repository,
                    creator_uuid=scope.resolve(
                        RequestIdentity
                    ).current_agent.uuid
                    if filters.is_only_my_entity
                    else None,
                    search_string=filters.search_string,
                )
            )
        return BotPage(count, [repo for repo, _ in rows], "Repositories")

    def build_list_keyboard(
        self, items: list[Repo], filters: BaseBotFilters
    ) -> InlineKeyboardBuilder:
        builder = InlineKeyboardBuilder()
        self.add_search(
            builder, filters, self.my_entities_button("My repos", filters)
        )
        self.add_choices(builder, RepoType, filters.repository_types)
        for repo in items:
            name = self.header_name_limit(
                self.display_url(repo.repository_url)
            )
            builder.row(
                self.item_button(
                    f"{repo.platform} · {name}", repo.uuid, filters.page
                )
            )
        return builder

    @staticmethod
    def display_url(url: str) -> str:
        parsed = urlsplit(url)
        return f"{parsed.netloc}{parsed.path.rstrip('/').removesuffix('.git')}"

    def get_details(
        self, repo_uuid: uuid_pkg.UUID, chat_id: str
    ) -> tuple[Repo, bool, CredentialStatus | None]:
        with self.composition.open(chat_id, telegram=True) as scope:
            repo = scope.resolve(ReadRepository).execute(repo_uuid)
            credentials = (
                scope.resolve(ReadRepositoryCredentials).execute(repo.uuid)
                if not repo.is_public_repository
                else None
            )
            can_update = True
            try:
                scope.resolve(RequestIdentity).authorization.check_repo_access(
                    repo
                )
            except NoAccessError:
                can_update = False
            return (
                repo,
                can_update,
                credentials.status if credentials else None,
            )

    async def handle_entity_click(
        self, callback: types.CallbackQuery, state: FSMContext
    ) -> None:
        repo_uuid, page = self.item_selection(callback)
        repo, can_update, credential_status = await asyncio.to_thread(
            self.get_details, repo_uuid, str(self.chat_id(callback))
        )
        filters = await self.detail_filters(
            state, callback.message.message_id, page
        )
        table = [
            ["Platform", repo.platform],
            ["Sync status", repo.sync_status],
            [
                "Sync last time",
                TimestampDisplay.format_datetime(repo.sync_last_datetime),
            ],
            ["Sync error", repo.sync_error],
            [
                "Local size",
                MemoryDisplay.byte_converter(repo.local_repository_size),
            ],
        ]
        if credential_status is not None:
            table.append(["Credentials", credential_status.value])
        builder = InlineKeyboardBuilder()
        if can_update:
            builder.row(
                types.InlineKeyboardButton(
                    text="↻ Update local repository",
                    callback_data=self.callback_data(
                        TelegramCallback.ACTION,
                        DecreesNames.LOCAL_UPDATE,
                        repo.uuid,
                    ),
                )
            )
        builder.row(
            *self.detail_buttons(
                repo.uuid,
                filters.page,
                self.browser_url(FrontendEntityPath.REPO, repo.uuid),
            )
        )
        await self.show_detail(
            callback,
            state,
            filters,
            self.display_url(repo.repository_url),
            builder,
            body=MonospaceTable.render(table, "Repository", lengths=[15, 38]),
        )

    async def handle_entity_decrees(
        self, callback: types.CallbackQuery
    ) -> None:
        action, repo_id = callback.data.removeprefix(
            self.callback_prefix(TelegramCallback.ACTION)
        ).rsplit(self.CALLBACK_SEPARATOR, 1)
        if action != DecreesNames.LOCAL_UPDATE:
            await self.expired_button(callback)
            return
        repo_uuid = is_valid_uuid(repo_id, UuidEntity.REPO)
        with self.composition.open(
            str(self.chat_id(callback)), telegram=True
        ) as scope:
            task = scope.resolve(ScheduleRepositorySync).execute(repo_uuid)
        await self.answer_callback(
            callback, f"Repository update scheduled. Task {task.uuid}"
        )
