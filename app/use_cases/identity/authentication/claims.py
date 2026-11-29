import enum


class JwtClaim(enum.StrEnum):
    AGENT_TYPE = "type"
    UUID = "uuid"
    DOMAIN = "domain"
    PANEL_UUID = "panel_uuid"
    EXPIRATION = "exp"
    PUBLIC_KEY_HASH = "hash_public_key"
    NONCE = "jti"


class JwtTokenType(enum.StrEnum):
    CHALLENGE = "challenge"


class OneTimeKey(enum.StrEnum):
    CHALLENGE = "user_auth_challenge"
    GRAFANA_TICKET = "grafana_ticket"
    TELEGRAM_LINK = "telegram_link"
