from datetime import datetime

import jwt

from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import UuidEntity
from app.use_cases.identity.authentication.claims import JwtClaim, JwtTokenType
from app.use_cases.identity.ports.tokens import ChallengeClaims
from app.use_cases.shared.errors import NoAccessError
from app.use_cases.shared.validation.values import is_valid_uuid


class JwtChallengeTokens:
    ALGORITHM = "HS256"

    def __init__(self, secret: str, domain: str) -> None:
        self.secret = secret
        self.domain = domain

    def issue(self, claims: ChallengeClaims, expires: datetime) -> str:
        payload = {
            JwtClaim.AGENT_TYPE: JwtTokenType.CHALLENGE,
            JwtClaim.UUID: str(claims.user_uuid),
            JwtClaim.PUBLIC_KEY_HASH: claims.public_key_hash,
            JwtClaim.DOMAIN: self.domain,
            JwtClaim.NONCE: claims.nonce,
            JwtClaim.EXPIRATION: expires,
        }
        return jwt.encode(payload, self.secret, algorithm=self.ALGORITHM)

    def decode(self, token: str) -> ChallengeClaims:
        required = [
            JwtClaim.EXPIRATION,
            JwtClaim.NONCE,
            JwtClaim.DOMAIN,
            JwtClaim.UUID,
            JwtClaim.AGENT_TYPE,
            JwtClaim.PUBLIC_KEY_HASH,
        ]
        try:
            payload = jwt.decode(
                token,
                self.secret,
                algorithms=[self.ALGORITHM],
                options={"require": required},
            )
        except jwt.ExpiredSignatureError as error:
            msg = "Challenge expired"
            raise NoAccessError(
                msg, code=ErrorCode.ACCESS_CHALLENGE_EXPIRED
            ) from error
        except jwt.InvalidTokenError as error:
            msg = "Challenge is invalid"
            raise NoAccessError(
                msg, code=ErrorCode.ACCESS_CHALLENGE_INVALID
            ) from error

        if payload[JwtClaim.AGENT_TYPE] != JwtTokenType.CHALLENGE:
            msg = "Challenge is invalid"
            raise NoAccessError(msg, code=ErrorCode.ACCESS_CHALLENGE_INVALID)
        if payload[JwtClaim.DOMAIN] != self.domain:
            msg = "Challenge domain mismatched"
            raise NoAccessError(
                msg,
                code=ErrorCode.ACCESS_CHALLENGE_DOMAIN_MISMATCH,
            )
        return ChallengeClaims(
            user_uuid=is_valid_uuid(
                str(payload[JwtClaim.UUID]), UuidEntity.USER
            ),
            public_key_hash=payload[JwtClaim.PUBLIC_KEY_HASH],
            nonce=payload[JwtClaim.NONCE],
        )
