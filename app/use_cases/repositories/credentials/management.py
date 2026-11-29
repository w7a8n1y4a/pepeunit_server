import uuid as uuid_pkg

from app.entities.identity.enums import AgentType
from app.entities.repositories.credentials import (
    GitCredentials,
    RepositoryCredential,
)
from app.entities.repositories.enums import CredentialStatus
from app.entities.repositories.repository import Repo
from app.entities.shared.identifiers import NotFoundEntity
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.credentials import RepositoryCredentialVault
from app.use_cases.repositories.catalog.validation import (
    RepositoryRestrictions,
)
from app.use_cases.repositories.credentials.platform import (
    ResolveRepositoryClient,
)
from app.use_cases.repositories.ports.worktrees import RepositoryStore
from app.use_cases.shared.validation.values import is_valid_object


class ReadRepositoryCredentials:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        credential_vault: RepositoryCredentialVault,
        repo_repository: RepositoryStore,
        repository_restrictions: RepositoryRestrictions,
    ) -> None:
        self.identity = identity
        self.credential_vault = credential_vault
        self.repo_repository = repo_repository
        self.repository_restrictions = repository_restrictions

    def execute(self, uuid: uuid_pkg.UUID) -> RepositoryCredential | None:
        self.identity.authorization.check_access([AgentType.USER])
        repo = self.repo_repository.get(uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        self.repository_restrictions.is_private_repository(repo)
        credentials = self.credential_vault.open(
            repo.cipher_credentials_private_repository
        )
        return credentials.for_user(self.identity.current_agent.uuid)


class SaveRepositoryCredentials:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        repo_repository: RepositoryStore,
        repository_restrictions: RepositoryRestrictions,
        verify_repository_credentials: VerifyRepositoryCredentials,
    ) -> None:
        self.identity = identity
        self.repo_repository = repo_repository
        self.repository_restrictions = repository_restrictions
        self.verify_repository_credentials = verify_repository_credentials

    def execute(self, uuid: uuid_pkg.UUID, data: GitCredentials) -> None:
        self.identity.authorization.check_access([AgentType.USER])
        repo = self.repo_repository.get(uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        self.repository_restrictions.is_private_repository(repo)
        self.verify_repository_credentials.execute(repo, data)
        self.repo_repository.update(repo.uuid, repo)


class VerifyRepositoryCredentials:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        credential_vault: RepositoryCredentialVault,
        resolve_repository_client: ResolveRepositoryClient,
    ) -> None:
        self.identity = identity
        self.credential_vault = credential_vault
        self.resolve_repository_client = resolve_repository_client

    def execute(self, repo: Repo, credentials: GitCredentials) -> None:
        stored = self.credential_vault.open(
            repo.cipher_credentials_private_repository
        )
        user_uuid = self.identity.current_agent.uuid
        stored.set_for_user(
            user_uuid,
            RepositoryCredential(credentials, CredentialStatus.NOT_VERIFIED),
        )
        repo.cipher_credentials_private_repository = (
            self.credential_vault.seal(stored)
        )
        status = (
            CredentialStatus.VALID
            if self.resolve_repository_client.execute(
                repo, True
            ).is_valid_token()
            else CredentialStatus.ERROR
        )
        stored.set_for_user(
            user_uuid, RepositoryCredential(credentials, status)
        )
        repo.cipher_credentials_private_repository = (
            self.credential_vault.seal(stored)
        )
