import contextlib
import uuid as uuid_pkg

from app.entities.identity.enums import AgentType
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.identifiers import JsonPayload, NotFoundEntity
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.repositories.ports.worktrees import (
    GitWorktrees,
    RepositoryStore,
)
from app.use_cases.repositories.shared.results import CommitPage, CommitSummary
from app.use_cases.shared.errors import GitRepoError
from app.use_cases.shared.queries.filters import CommitQuery
from app.use_cases.shared.validation.values import (
    is_valid_json,
    is_valid_object,
)


class ListRepositoryCommits:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        git_repo_repository: GitWorktrees,
        repo_repository: RepositoryStore,
    ) -> None:
        self.identity = identity
        self.git_repo_repository = git_repo_repository
        self.repo_repository = repo_repository

    def execute(self, uuid: uuid_pkg.UUID, filters: CommitQuery) -> CommitPage:
        self.identity.authorization.check_access([AgentType.USER])
        repo = self.repo_repository.get(uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        self.identity.authorization.check_visibility(repo)
        total, page = self.git_repo_repository.query_branch_commits(
            repo,
            filters.repo_branch,
            filters.offset,
            filters.limit,
            only_tag=filters.only_tag,
            search=filters.search_string,
        )
        return CommitPage(
            count=total, commits=[CommitSummary(**item) for item in page]
        )


class ListFirmwarePlatforms:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        git_repo_repository: GitWorktrees,
        repo_repository: RepositoryStore,
    ) -> None:
        self.identity = identity
        self.git_repo_repository = git_repo_repository
        self.repo_repository = repo_repository

    def execute(
        self,
        uuid: uuid_pkg.UUID,
        target_commit: str | None = None,
        target_tag: str | None = None,
        branch: str | None = None,
    ) -> list[tuple[str, str]]:
        self.identity.authorization.check_access([AgentType.USER])
        repo = self.repo_repository.get(uuid)
        is_valid_object(repo, NotFoundEntity.REPO)
        self.identity.authorization.check_visibility(repo)
        platforms = []
        if repo.releases_data:
            releases = is_valid_json(
                repo.releases_data, JsonPayload.RELEASES_FOR_COMPILE_REPO
            )
            if target_tag:
                with contextlib.suppress(KeyError):
                    platforms = releases[target_tag]
            elif target_commit:
                commit = self.git_repo_repository.get_commit_with_tag(
                    repo, branch, target_commit
                )
                if commit and commit.get("tag"):
                    platforms = releases[commit["tag"]]
            else:
                page = self.git_repo_repository.get_branch_tagged_commits_page(
                    repo, branch, 0, 1
                )
                target = page[0] if page else None
                if not target:
                    msg = "Version is missing: The tags are not in the repository"
                    raise GitRepoError(
                        msg, code=ErrorCode.GIT_REPO_VERSION_MISSING
                    )
                platforms = releases[target["tag"]]
        return platforms
