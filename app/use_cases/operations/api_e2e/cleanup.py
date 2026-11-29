import uuid as uuid_pkg

from app.entities.identity.enums import AgentType, UserRole
from app.entities.identity.user import User
from app.use_cases.federation.ports.collection import PeerStore
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.operations.api_e2e.names import ApiE2EDataNames
from app.use_cases.operations.api_e2e.resources import TestAccountCleanup
from app.use_cases.shared.queries.filters import PeerQuery, UserQuery


class ClearApiE2EData:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        names: ApiE2EDataNames,
        peers: PeerStore,
        test_account_cleanup: TestAccountCleanup,
        users: UserStore,
    ) -> None:
        self.identity = identity
        self.names = names
        self.peers = peers
        self.test_account_cleanup = test_account_cleanup
        self.users = users

    def execute(self, run_id: str | None) -> None:
        self.identity.authorization.check_access(
            [AgentType.USER], [UserRole.OWNER]
        )
        accounts = self.find_test_accounts(run_id)
        for account in accounts:
            self.test_account_cleanup.delete_units(account.uuid)
        for account in accounts:
            self.test_account_cleanup.delete_account(account, run_id)
        _, peers = self.peers.list(PeerQuery())
        for peer in peers:
            if not self.names.matches_peer(peer.url, run_id):
                continue
            if self.peers.get(peer.uuid, for_update=True) is not None:
                self.peers.delete(peer.uuid)

    def find_test_accounts(self, run_id: str | None) -> list[User]:
        prefix = self.names.LOGIN_PREFIX
        _, users = self.users.list(
            UserQuery(search_string=f"{prefix}{run_id or ''}")
        )
        candidates = {user.uuid: user for user in users}
        if run_id is None:
            _, legacy = self.users.list(
                UserQuery(search_string=self.names.legacy_hash)
            )
            candidates.update((user.uuid, user) for user in legacy)
            for digest in self.names.LEGACY_USER_KEY_HASHES:
                user = self.users.get_user_by_hash_public_key(digest)
                if user is not None:
                    candidates[user.uuid] = user
        return [
            user
            for user in candidates.values()
            if self.names.matches_account(user, run_id)
        ]


class RemoveTestAccount:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        names: ApiE2EDataNames,
        test_account_cleanup: TestAccountCleanup,
        users: UserStore,
    ) -> None:
        self.identity = identity
        self.names = names
        self.test_account_cleanup = test_account_cleanup
        self.users = users

    def execute(self, uuid: uuid_pkg.UUID, hash_public_key: str) -> None:
        self.identity.authorization.check_access([AgentType.BACKEND])
        account = self.users.get(uuid, for_update=True)
        if account is None or not self.names.matches_registered_account(
            account, hash_public_key
        ):
            return
        self.test_account_cleanup.delete_units(account.uuid)
        self.test_account_cleanup.delete_account(account, None)
