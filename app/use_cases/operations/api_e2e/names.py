import hashlib
import re
from urllib.parse import urlsplit

from app.entities.identity.enums import UserRole
from app.entities.identity.user import User


class ApiE2EDataNames:
    LOGIN_PREFIX = "api_e2e_"
    RUN_ID_PATTERN = r"[0-9a-f]{7}"
    LOGIN_PATTERN = re.compile(
        rf"{LOGIN_PREFIX}({RUN_ID_PATTERN})_[a-z][0-9a-f]{{3,}}"
    )
    PEER_PATTERN = re.compile(
        rf"http://127\.0\.0\.1:1/api-e2e/({RUN_ID_PATTERN})/"
        r"(?:crud|scan)/instances/current"
    )
    PREVIOUS_PEER_PATTERN = re.compile(
        rf"http://127\.0\.0\.1:1/({RUN_ID_PATTERN})/"
        r"(?:scan/)?instances/current"
    )
    LEGACY_TEST_HASH_LENGTH = 5
    LEGACY_USER_KEY_HASHES = (
        "0d234c05b7db367517871a851d3817db3280ec9eb6602cd9829a1932e848b99d",
        "94c4c414cd55998c98229b7f2f19623db25b0eb11052659ed6df6f27829a7820",
    )

    def __init__(self, domain: str, current_url: str) -> None:
        self.current_url = current_url
        digest = hashlib.md5(
            domain.encode("utf-8"), usedforsecurity=False
        ).hexdigest()
        self.legacy_hash = digest[: self.LEGACY_TEST_HASH_LENGTH]
        self.legacy_login_pattern = re.compile(
            rf"(?:regular|admin)_{self.legacy_hash}|"
            rf"extra_{self.legacy_hash}_[0-9a-f]{{5}}[0-9a-fxy]"
        )
        path = re.escape(urlsplit(current_url).path)
        self.legacy_peer_pattern = re.compile(
            rf"https://[a-z_]+-[0-9a-f]{{6}}-{self.legacy_hash}"
            rf"\.pepeunit\.test{path}|"
            rf"http://127\.0\.0\.1:1/{self.legacy_hash}/instances/current"
        )

    def matches_account(self, user: User, run_id: str | None) -> bool:
        if user.role == UserRole.OWNER:
            return False
        match = self.LOGIN_PATTERN.fullmatch(user.login or "")
        if match:
            return user.telegram_chat_id is None and (
                run_id is None or match[1] == run_id
            )
        return run_id is None and (
            user.hash_public_key in self.LEGACY_USER_KEY_HASHES
            or self.legacy_login_pattern.fullmatch(user.login or "")
            is not None
        )

    def matches_registered_account(self, user: User, key_hash: str) -> bool:
        match = self.LOGIN_PATTERN.fullmatch(user.login or "")
        if match and user.hash_public_key == key_hash:
            return self.matches_account(user, match[1])
        return False

    def matches_peer(self, url: str, run_id: str | None) -> bool:
        if url == self.current_url:
            return False
        match = self.PEER_PATTERN.fullmatch(
            url
        ) or self.PREVIOUS_PEER_PATTERN.fullmatch(url)
        if match:
            return run_id is None or match[1] == run_id
        return (
            run_id is None
            and self.legacy_peer_pattern.fullmatch(url) is not None
        )
