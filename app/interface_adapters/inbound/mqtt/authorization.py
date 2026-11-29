import logging
from hashlib import sha256
from threading import Lock

from cachetools import TTLCache

from app.interface_adapters.inbound.scope import UseCaseProvider
from app.use_cases.devices.units.access import AuthorizeMqttTopic
from app.use_cases.identity.authentication.identity import RequestIdentity


class MqttTopicAuthorization:
    CACHE_MAX_SIZE = 16_384
    CACHE_TTL_SECONDS = 60

    def __init__(self, composition: UseCaseProvider) -> None:
        self.composition = composition
        self.allowed: TTLCache[tuple[bytes, str, bool], bool] = TTLCache(
            maxsize=self.CACHE_MAX_SIZE, ttl=self.CACHE_TTL_SECONDS
        )
        self.cache_lock = Lock()

    def authorize(self, token: str, topic: str, *, is_subscribe: bool) -> bool:
        try:
            key = sha256(token.encode()).digest(), topic, is_subscribe
            with self.cache_lock:
                if self.allowed.get(key):
                    return True

            with self.composition.open(token) as scope:
                scope.resolve(AuthorizeMqttTopic).execute(
                    topic, is_subscribe=is_subscribe
                )
                auth = scope.resolve(RequestIdentity).auth
        except Exception as error:
            logging.info("%r", error)
            return False

        if not auth.has_expiration:
            with self.cache_lock:
                self.allowed[key] = True
        return True
