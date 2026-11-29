import secrets
import string


class RandomText:
    ALPHABET = string.ascii_letters + string.digits

    @classmethod
    def alphanumeric(cls, length: int) -> str:
        return "".join(secrets.choice(cls.ALPHABET) for _ in range(length))
