from aiogram import F, types
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.utils.keyboard import InlineKeyboardBuilder

from app.entities.identity.enums import AgentType, UserRole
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
from app.interface_adapters.inbound.telegram.shared.routing import (
    TelegramRouter,
)
from app.use_cases.devices.firmware.batch import ScheduleFleetUpdate
from app.use_cases.federation.collection.scan import ScheduleFederationScan
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.operations.api_e2e.launch import ScheduleApiE2ETests
from app.use_cases.repositories.synchronization.scheduling import (
    ScheduleRepositoryFleetSync,
)


class ControlBotRouter(TelegramRouter):
    def __init__(
        self, composition: UseCaseProvider, presentation: TelegramPresentation
    ) -> None:
        self.composition = composition
        super().__init__(presentation, EntityNames.CONTROL)
        self.router.message(Command(CommandNames.CONTROL.value))(
            self.show_control
        )
        self.router.callback_query(
            F.data.startswith(self.callback_prefix(TelegramCallback.ACTION))
        )(self.handle_entity_decrees)

    async def show_control(
        self, message: types.Message, state: FSMContext
    ) -> None:
        await state.clear()
        with self.composition.open(
            str(self.chat_id(message)), telegram=True
        ) as scope:
            access = scope.resolve(RequestIdentity)
            access.authorization.check_access(
                [AgentType.USER], [UserRole.ADMIN]
            )
            can_run_tests = access.authorization.role_is_allowed(
                access.current_agent.role, (UserRole.OWNER,)
            )
        actions = [
            (DecreesNames.UPDATE_ALL_REPOS, "Update all repositories"),
            (
                DecreesNames.UPDATE_ALL_UNITS_FIRMWARE,
                "Update all unit firmware",
            ),
        ]
        if self.presentation.configuration.get().pu_ff_federation_enable:
            actions.insert(0, (DecreesNames.SCAN_ALL, "Scan all peers"))
        if can_run_tests:
            actions.insert(
                0, (DecreesNames.INTEGRATION_TESTS, "Run integration tests")
            )
        builder = InlineKeyboardBuilder()
        for decree, label in actions:
            builder.row(
                types.InlineKeyboardButton(
                    text=label,
                    callback_data=self.callback_data(
                        TelegramCallback.ACTION, decree
                    ),
                )
            )
        await self.respond(
            message, "Instance administration", builder.as_markup()
        )

    async def handle_entity_decrees(
        self, callback: types.CallbackQuery
    ) -> None:
        action = callback.data.removeprefix(
            self.callback_prefix(TelegramCallback.ACTION)
        ).split(self.CALLBACK_SEPARATOR, 1)[0]
        chat_id = str(self.chat_id(callback))
        with self.composition.open(chat_id, telegram=True) as scope:
            match action:
                case DecreesNames.INTEGRATION_TESTS:
                    task = scope.resolve(ScheduleApiE2ETests).execute()
                case DecreesNames.SCAN_ALL:
                    task = scope.resolve(ScheduleFederationScan).execute()
                case DecreesNames.UPDATE_ALL_REPOS:
                    task = scope.resolve(ScheduleRepositoryFleetSync).execute()
                case DecreesNames.UPDATE_ALL_UNITS_FIRMWARE:
                    task = scope.resolve(ScheduleFleetUpdate).execute()
                case _:
                    await self.expired_button(callback)
                    return
        await self.answer_callback(
            callback, f"Operation scheduled. Task {task.uuid}"
        )
