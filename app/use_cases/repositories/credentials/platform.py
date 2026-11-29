from app.entities.identity.enums import AgentType
from app.entities.repositories.enums import CredentialStatus
from app.entities.repositories.repository import Repo
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.credentials import RepositoryCredentialVault
from app.use_cases.repositories.catalog.validation import (
    RepositoryRestrictions,
)
from app.use_cases.repositories.ports.platform import (
    GitPlatform as GitPlatformGateway,
)
from app.use_cases.repositories.ports.platform import GitProjectClient
from app.use_cases.shared.errors import RepoError


class ResolveRepositoryClient:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        credential_vault: RepositoryCredentialVault,
        platforms: GitPlatformGateway,
        repository_restrictions: RepositoryRestrictions,
    ) -> None:
        self.identity = identity
        self.credential_vault = credential_vault
        self.platforms = platforms
        self.repository_restrictions = repository_restrictions

    def execute(
        self, repo: Repo, skip_check_credentials: bool = False
    ) -> GitProjectClient:
        if not skip_check_credentials:
            self.repository_restrictions.is_valid_private_repository(repo)
        credentials = None
        if not repo.is_public_repository:
            all_repository_credentials = self.credential_vault.open(
                repo.cipher_credentials_private_repository
            )
            if self.identity.current_agent.type == AgentType.USER:
                credentials_with_status = all_repository_credentials.for_user(
                    self.identity.current_agent.uuid
                )
                if not credentials_with_status:
                    msg = "This User has no Credentials"
                    raise RepoError(
                        msg, code=ErrorCode.REPO_USER_NO_CREDENTIALS
                    )
                if credentials_with_status.status == CredentialStatus.ERROR:
                    msg = "Credentials has no permission, status: Error"
                    raise RepoError(msg, code=ErrorCode.REPO_CREDENTIALS_ERROR)
                if (
                    not skip_check_credentials
                    and credentials_with_status.status
                    == CredentialStatus.NOT_VERIFIED
                ):
                    msg = "Credentials has no permission, status: NotVerified"
                    raise RepoError(
                        msg, code=ErrorCode.REPO_CREDENTIALS_NOT_VERIFIED
                    )
                credentials = credentials_with_status.credentials
            elif self.identity.current_agent.type == AgentType.BACKEND:
                credentials = all_repository_credentials.first_valid()
        return self.platforms.client(repo, credentials)
