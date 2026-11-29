import json
from dataclasses import asdict

from pydantic import TypeAdapter

from app.entities.repositories.credentials import (
    RepositoryCredential,
    RepositoryCredentials,
)
from app.entities.shared.identifiers import JsonPayload
from app.use_cases.identity.ports.credentials import TextCipher
from app.use_cases.shared.validation.values import is_valid_json


class EncryptedRepositoryCredentialVault:
    def __init__(self, cipher: TextCipher) -> None:
        self.cipher = cipher
        self.codec = TypeAdapter(dict[str, RepositoryCredential])

    def open(self, ciphertext: str | None) -> RepositoryCredentials:
        if not ciphertext:
            return RepositoryCredentials()
        data = is_valid_json(
            self.cipher.decrypt(ciphertext),
            JsonPayload.CIPHER_CREDENTIALS_PRIVATE_REPOSITORY,
        )
        return RepositoryCredentials(self.codec.validate_python(data))

    def seal(self, credentials: RepositoryCredentials) -> str:
        return self.cipher.encrypt(
            json.dumps(
                {
                    key: asdict(value)
                    for key, value in credentials.entries.items()
                }
            )
        )
