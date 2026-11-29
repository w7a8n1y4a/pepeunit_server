import datetime as dt

from app.entities.identity.enums import AgentType, UserRole, UserStatus
from app.entities.identity.user import User
from app.entities.notifications.preferences import NotificationSettings
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.identity.accounts.grafana import EnsureGrafanaOrganization
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.accounts import IconStore, UserStore
from app.use_cases.identity.ports.tokens import IdentitySignature
from app.use_cases.notifications.ports.storage import NotificationSettingsStore
from app.use_cases.shared.errors import UserError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.ports.images import IconImages


class RegisterUser:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        ensure_grafana_organization: EnsureGrafanaOrganization,
        icon_repository: IconStore,
        images: IconImages,
        notification_settings_repository: NotificationSettingsStore,
        runtime: InstanceConfiguration,
        signature: IdentitySignature,
        user_repository: UserStore,
    ) -> None:
        self.identity = identity
        self.ensure_grafana_organization = ensure_grafana_organization
        self.icon_repository = icon_repository
        self.images = images
        self.notification_settings_repository = (
            notification_settings_repository
        )
        self.runtime = runtime
        self.signature = signature
        self.user_repository = user_repository

    def execute(self, public_key: str) -> User:
        self.identity.authorization.check_access([AgentType.BOT])
        public_key, hash_public_key = self.signature.canonical_key(public_key)
        self.check_user_count()
        user = User(
            public_key=public_key,
            hash_public_key=hash_public_key,
            role=UserRole.USER,
            status=UserStatus.ACTIVE,
            create_datetime=dt.datetime.now(dt.UTC),
        )
        user.icon_uuid = self.icon_repository.stage_image(
            self.images.generate(public_key)
        ).uuid
        user = self.user_repository.create(user)
        self.notification_settings_repository.create(
            NotificationSettings.for_user(user.uuid)
        )
        if self.runtime.get().pu_ff_grafana_integration_enable:
            self.ensure_grafana_organization.execute(user.uuid)
        return self.user_repository.get(user.uuid)

    def check_user_count(self) -> None:
        limit = int(self.runtime.get().pu_instance_user_max_count)
        count = self.user_repository.get_all_count()
        if count < limit:
            return
        msg = f"User count is {count}, the limit is {limit}"
        raise UserError(msg, code=ErrorCode.USER_COUNT_LIMIT)
