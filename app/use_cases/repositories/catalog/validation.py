from app.entities.repositories.enums import GitPlatform
from app.entities.repositories.repository import Repo
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.identity.ports.credentials import RepositoryCredentialVault
from app.use_cases.repositories.shared.commands import RegisterRepository
from app.use_cases.shared.errors import RepoError


class RepositoryRestrictions:
    def __init__(self, *, credential_vault: RepositoryCredentialVault) -> None:
        self.credential_vault = credential_vault

    @staticmethod
    def is_valid_repo_url(repo: RegisterRepository | Repo):
        url = repo.repository_url
        if url[-4:] != ".git" or not (
            url.find("https://") == 0 or url.find("http://") == 0
        ):
            msg = "Repo URL is not correct check the .git at the end of the link and the correctness of https / http"
            raise RepoError(msg, code=ErrorCode.REPO_URL_INVALID)

    def is_valid_private_repository(self, data: RegisterRepository | Repo):
        if (
            isinstance(data, RegisterRepository)
            and (not data.is_public_repository)
            and (
                not data.credentials
                or (
                    not data.credentials.username
                    or not data.credentials.pat_token
                )
            )
        ):
            msg = "Credentials is not valid"
            raise RepoError(msg, code=ErrorCode.REPO_CREDENTIALS_INVALID)
        if isinstance(data, Repo) and (not data.is_public_repository):
            all_repository_credentials = self.credential_vault.open(
                data.cipher_credentials_private_repository
            )
            if not all_repository_credentials.entries:
                msg = "Credentials not Exist"
                raise RepoError(msg, code=ErrorCode.REPO_CREDENTIALS_MISSING)
            if not all_repository_credentials.first_valid():
                msg = "No valid credentials in credential list"
                raise RepoError(msg, code=ErrorCode.REPO_NO_VALID_CREDENTIALS)

    @staticmethod
    def is_private_repository(data: RegisterRepository | Repo):
        if data.is_public_repository:
            msg = "This Repository is Public"
            raise RepoError(msg, code=ErrorCode.REPO_PUBLIC)

    @staticmethod
    def is_valid_platform(repo: RegisterRepository | Repo):
        if repo.platform not in list(GitPlatform):
            msg = "Platform {} is not supported - available: {}".format(
                repo.platform, ", ".join(list(GitPlatform))
            )
            raise RepoError(msg, code=ErrorCode.REPO_PLATFORM_UNSUPPORTED)
