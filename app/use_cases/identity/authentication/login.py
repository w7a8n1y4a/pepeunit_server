import secrets
from datetime import UTC, datetime, timedelta

from app.entities.identity.user import User
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.identity.authentication.claims import OneTimeKey
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.identity.ports.one_time_values import OneTimeValues
from app.use_cases.identity.ports.tokens import (
    ChallengeClaims,
    ChallengeTokens,
    IdentitySignature,
)
from app.use_cases.shared.errors import NoAccessError, UserError


class LoginChallenges:
    TTL_SECONDS = 120
    NONCE_BYTES = 32
    HASH_LENGTH = 64

    def __init__(
        self,
        users: UserStore,
        tokens: ChallengeTokens,
        signature: IdentitySignature,
        pending: OneTimeValues,
    ) -> None:
        self.users = users
        self.tokens = tokens
        self.signature = signature
        self.pending = pending

    def normalize_public_key_hash(self, hash_public_key: str) -> str:
        digest = hash_public_key.strip().lower()
        if len(digest) != self.HASH_LENGTH or any(
            char not in "0123456789abcdef" for char in digest
        ):
            msg = "Public key hash is not correct"
            raise UserError(
                msg,
                code=ErrorCode.USER_PUBLIC_KEY_HASH_INVALID,
            )
        return digest

    async def issue(self, user: User) -> str:
        nonce = secrets.token_urlsafe(self.NONCE_BYTES)
        claims = ChallengeClaims(
            user_uuid=user.uuid,
            public_key_hash=user.hash_public_key,
            nonce=nonce,
        )
        expires = datetime.now(UTC) + timedelta(seconds=self.TTL_SECONDS)
        token = self.tokens.issue(claims, expires)
        await self.pending.put(
            f"{OneTimeKey.CHALLENGE}:{nonce}", str(user.uuid), self.TTL_SECONDS
        )
        return token

    async def accept(self, challenge: str, signature: str) -> User:
        claims = self.tokens.decode(challenge)
        user = self.users.get(claims.user_uuid)
        if user is None or user.hash_public_key != claims.public_key_hash:
            msg = "Challenge is invalid"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_CHALLENGE_INVALID)

        self.signature.verify(user.public_key, challenge, signature)
        stored = await self.pending.take(
            f"{OneTimeKey.CHALLENGE}:{claims.nonce}"
        )
        if stored != str(user.uuid):
            msg = "Challenge is used or expired"
            raise NoAccessError(
                msg,
                code=ErrorCode.ACCESS_CHALLENGE_USED_OR_EXPIRED,
            )
        return user
