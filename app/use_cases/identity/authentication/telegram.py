import secrets
from dataclasses import dataclass

from app.entities.identity.enums import AgentType, UserStatus
from app.entities.identity.user import User
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import NotFoundEntity, UuidEntity
from app.use_cases.identity.authentication.claims import OneTimeKey
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.identity.ports.one_time_values import OneTimeValues
from app.use_cases.shared.errors import FeatureFlagError, NoAccessError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.validation.values import (
    is_valid_object,
    is_valid_uuid,
)


@dataclass(frozen=True, slots=True, kw_only=True)
class TelegramVerification:
    bot_url: str
    code: str


class OfferTelegramVerification:
    VERIFICATION_CODE_BYTES = 24

    VERIFICATION_CODE_TTL = 60

    def __init__(
        self,
        *,
        identity: RequestIdentity,
        runtime: InstanceConfiguration,
        verifications: OneTimeValues,
    ) -> None:
        self.identity = identity
        self.runtime = runtime
        self.verifications = verifications

    async def execute(self) -> TelegramVerification:
        settings = self.runtime.get()
        if not settings.pu_ff_telegram_bot_enable:
            msg = "This feature has been disabled by the instance Owner"
            raise FeatureFlagError(msg, code=ErrorCode.FEATURE_DISABLED)
        self.identity.authorization.check_access([AgentType.USER])
        code = secrets.token_urlsafe(self.VERIFICATION_CODE_BYTES)
        await self.verifications.put(
            f"{OneTimeKey.TELEGRAM_LINK}:{code}",
            str(self.identity.current_agent.uuid),
            self.VERIFICATION_CODE_TTL,
        )
        return TelegramVerification(
            bot_url=settings.pu_telegram_bot_link, code=code
        )


class VerifyTelegramAccount:
    LEGACY_VERIFICATION_CODE_LENGTH = 8

    def __init__(
        self, *, user_repository: UserStore, verifications: OneTimeValues
    ) -> None:
        self.user_repository = user_repository
        self.verifications = verifications

    async def execute(
        self, telegram_chat_id: str, verification_code: str
    ) -> User:
        stored_uuid = await self.verifications.take(
            f"{OneTimeKey.TELEGRAM_LINK}:{verification_code}"
        )
        if (
            stored_uuid is None
            and len(verification_code) == self.LEGACY_VERIFICATION_CODE_LENGTH
            and verification_code.isascii()
            and verification_code.isalnum()
        ):
            stored_uuid = await self.verifications.take(verification_code)
        is_valid_object(stored_uuid, NotFoundEntity.VERIFICATION_CODE)
        user_uuid = is_valid_uuid(stored_uuid, UuidEntity.USER)
        user = self.user_repository.get(user_uuid, for_update=True)
        is_valid_object(user, NotFoundEntity.USER)
        if user.status == UserStatus.BLOCKED:
            msg = "User is blocked"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_USER_BLOCKED)
        self.user_repository.is_valid_telegram_chat_id(
            telegram_chat_id, user.uuid
        )
        user.telegram_chat_id = telegram_chat_id
        return self.user_repository.update(user.uuid, user)
