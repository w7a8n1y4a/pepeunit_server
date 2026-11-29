import uuid as uuid_pkg
from dataclasses import dataclass, field

from app.entities.repositories.enums import CredentialStatus


@dataclass(frozen=True, slots=True)
class GitCredentials:
    username: str
    pat_token: str


@dataclass(frozen=True, slots=True)
class RepositoryCredential:
    credentials: GitCredentials
    status: CredentialStatus


@dataclass(slots=True)
class RepositoryCredentials:
    entries: dict[str, RepositoryCredential] = field(default_factory=dict)

    def for_user(
        self, user_uuid: uuid_pkg.UUID
    ) -> RepositoryCredential | None:
        return self.entries.get(str(user_uuid))

    def set_for_user(
        self, user_uuid: uuid_pkg.UUID, credential: RepositoryCredential
    ) -> None:
        self.entries[str(user_uuid)] = credential

    def first_valid(self) -> GitCredentials | None:
        for credential in self.entries.values():
            if credential.status == CredentialStatus.VALID:
                return credential.credentials
        return None
