from dataclasses import dataclass

from app.entities.identity.enums import UserRole, UserStatus
from app.use_cases.identity.permissions.authorization import Authorization
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.shared.ports.configuration import InstanceConfiguration


@dataclass(frozen=True, slots=True, kw_only=True)
class TelegramMenuAccess:
    role: UserRole | None = None
    is_blocked: bool = False
    can_view_dashboards: bool = False
    can_view_notifications: bool = False
    can_manage_instance: bool = False


class ReadTelegramMenu:
    def __init__(
        self, *, runtime: InstanceConfiguration, user_repository: UserStore
    ) -> None:
        self.runtime = runtime
        self.user_repository = user_repository

    def execute(self, chat_id: int) -> TelegramMenuAccess:
        user = self.user_repository.get_user_by_telegram_id(str(chat_id))
        if user is None:
            return TelegramMenuAccess()
        if user.status == UserStatus.BLOCKED:
            return TelegramMenuAccess(is_blocked=True)
        if user.status != UserStatus.ACTIVE or user.role not in UserRole:
            return TelegramMenuAccess()
        instance = self.runtime.get()
        return TelegramMenuAccess(
            role=UserRole(user.role),
            can_view_dashboards=instance.pu_ff_grafana_integration_enable,
            can_view_notifications=instance.pu_ff_notification_enable,
            can_manage_instance=Authorization.role_is_allowed(
                user.role, (UserRole.ADMIN,)
            ),
        )
