from typing import Protocol

from app.entities.repositories.credentials import RepositoryCredentials


class RepositoryCredentialVault(Protocol):
    def open(self, ciphertext: str | None) -> RepositoryCredentials: ...

    def seal(self, credentials: RepositoryCredentials) -> str: ...


class TextCipher(Protocol):
    def encrypt(self, value: str) -> str: ...

    def decrypt(self, value: str) -> str: ...
