from dataclasses import dataclass

from app.entities.repositories.credentials import GitCredentials
from app.entities.repositories.enums import GitPlatform


@dataclass(frozen=True, slots=True, kw_only=True)
class RegisterRepository:
    platform: GitPlatform
    repository_url: str
    is_public_repository: bool
    credentials: GitCredentials | None = None
