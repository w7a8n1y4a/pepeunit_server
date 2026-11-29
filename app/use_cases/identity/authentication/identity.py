from app.use_cases.identity.authentication.sessions import AgentSession
from app.use_cases.identity.permissions.authorization import Authorization
from app.use_cases.identity.ports.accounts import PermissionStore
from app.use_cases.identity.ports.credentials import RepositoryCredentialVault


class RequestIdentity:
    def __init__(
        self,
        permission_repository: PermissionStore,
        auth: AgentSession,
        credentials: RepositoryCredentialVault,
    ) -> None:
        self.auth = auth
        self.current_agent = auth.current_agent
        self.authorization = Authorization(
            permission_repository, self.current_agent, credentials
        )
