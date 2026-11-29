from dataclasses import dataclass

from app.entities.identity.enums import UserRole
from app.interface_adapters.inbound.telegram.protocol import CommandNames
from app.use_cases.identity.telegram.commands import TelegramMenuAccess


@dataclass(frozen=True, slots=True, kw_only=True)
class TelegramCommand:
    command: str
    description: str


@dataclass(frozen=True, slots=True, kw_only=True)
class TelegramCommandSet:
    commands: list[TelegramCommand]
    role: UserRole | None = None
    is_blocked: bool = False


class TelegramCommandPresenter:
    PUBLIC_COMMANDS = (
        (CommandNames.START, "Start or link your Pepeunit account"),
        (CommandNames.HELP, "Show available commands"),
        (CommandNames.INFO, "Instance metrics"),
    )

    ACCOUNT_COMMANDS = (
        (CommandNames.REPO, "Browse repositories"),
        (CommandNames.UNIT, "Browse units, topics and logs"),
        (CommandNames.PEERS, "Browse known peers"),
    )

    @classmethod
    def render(cls, access: TelegramMenuAccess) -> TelegramCommandSet:
        entries = list(cls.PUBLIC_COMMANDS)
        if access.role is not None:
            entries.extend(cls.ACCOUNT_COMMANDS)
        if access.can_view_dashboards:
            entries.append((CommandNames.DASHBOARD, "Browse your dashboards"))
        if access.can_view_notifications:
            entries.append(
                (CommandNames.ALERTS, "Alerts and operation results")
            )
        if access.can_manage_instance:
            entries.append((CommandNames.CONTROL, "Instance administration"))
        return TelegramCommandSet(
            commands=[
                TelegramCommand(command=name.value, description=description)
                for name, description in entries
            ],
            role=access.role,
            is_blocked=access.is_blocked,
        )
