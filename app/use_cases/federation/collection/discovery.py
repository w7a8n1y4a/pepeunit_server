import logging
from collections.abc import Callable, Sequence
from datetime import UTC, datetime

from app.entities.federation.enums import PeerTrustStatus
from app.entities.federation.peer import Peer
from app.use_cases.federation.peers.validation import PeerAddressesPolicy
from app.use_cases.federation.ports.collection import PeerStore
from app.use_cases.federation.shared.results import PublicRepository
from app.use_cases.repositories.catalog.registration import (
    RegisterGitRepository,
)
from app.use_cases.repositories.ports.worktrees import RepositoryStore
from app.use_cases.repositories.shared.commands import RegisterRepository
from app.use_cases.shared.queries.filters import PeerQuery, RepoQuery


class ImportDiscoveredResources:
    def __init__(
        self,
        *,
        instance_url: str,
        peer_addresses_policy: PeerAddressesPolicy,
        peer_repository: PeerStore,
        register_git_repository: RegisterGitRepository,
        repo_repository: RepositoryStore,
        rollback: Callable[[], None],
    ) -> None:
        self.instance_url = instance_url
        self.peer_addresses_policy = peer_addresses_policy
        self.peer_repository = peer_repository
        self.register_git_repository = register_git_repository
        self.repo_repository = repo_repository
        self.rollback = rollback

    def insert_discovered_urls(self, urls: Sequence[str]) -> None:
        count, peers = self.peer_repository.list(PeerQuery())
        known_urls = {peer.url for peer in peers}
        known_urls.add(
            self.peer_addresses_policy.peer_origin(self.instance_url)
        )
        for url in sorted(set(urls)):
            try:
                valid_url = self.peer_addresses_policy.is_valid_url(url)
                if valid_url in known_urls:
                    continue
                self.peer_repository.create(
                    Peer(
                        url=valid_url,
                        trust_status=PeerTrustStatus.PENDING.value,
                        create_datetime=datetime.now(UTC),
                    )
                )
            except Exception as error:
                self.rollback()
                logging.warning(
                    "Skip discovered peer %s: %s", url, type(error).__name__
                )
            else:
                known_urls.add(valid_url)

    def insert_discovered_repos(
        self, repos: Sequence[PublicRepository]
    ) -> None:
        _, known_repos = self.repo_repository.list(RepoQuery())
        known_urls = {
            repo.repository_url for repo, child_unit_count in known_repos
        }
        for repo in repos:
            if repo.url in known_urls:
                continue
            try:
                self.register_git_repository.execute(
                    RegisterRepository(
                        platform=repo.platform,
                        repository_url=repo.url,
                        is_public_repository=True,
                    ),
                    is_api=True,
                )
            except Exception as error:
                self.rollback()
                logging.warning(
                    "Skip discovered repo %s: %s",
                    repo.url,
                    type(error).__name__,
                )
            else:
                known_urls.add(repo.url)
