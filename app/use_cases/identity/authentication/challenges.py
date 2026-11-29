from app.entities.identity.agent import AgentUser
from app.entities.identity.enums import AgentType
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.authentication.login import LoginChallenges
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.identity.ports.tokens import AgentTokens
from app.use_cases.shared.validation.values import is_valid_object


class IssueLoginChallenge:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        challenge_service: LoginChallenges,
        user_repository: UserStore,
    ) -> None:
        self.identity = identity
        self.challenge_service = challenge_service
        self.user_repository = user_repository

    async def execute(self, hash_public_key: str) -> str:
        self.identity.authorization.check_access([AgentType.BOT])
        digest = self.challenge_service.normalize_public_key_hash(
            hash_public_key
        )
        user = self.user_repository.get_user_by_hash_public_key(digest)
        is_valid_object(user, NotFoundEntity.USER)
        return await self.challenge_service.issue(user)


class AuthenticateUser:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        challenge_service: LoginChallenges,
        tokens: AgentTokens,
    ) -> None:
        self.identity = identity
        self.challenge_service = challenge_service
        self.tokens = tokens

    async def execute(self, challenge: str, signature: str) -> str:
        self.identity.authorization.check_access([AgentType.BOT])
        user = await self.challenge_service.accept(challenge, signature)
        return self.tokens.issue(AgentUser.from_user(user))
