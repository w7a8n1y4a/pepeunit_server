from app.entities.repositories.repository import Repo
from app.use_cases.repositories.ports.worktrees import GitWorktrees
from app.use_cases.repositories.shared.results import RepositoryDetails


class RepositoryDetailsReader:
    def __init__(self, *, local_git_repo_repository: GitWorktrees) -> None:
        self.local_git_repo_repository = local_git_repo_repository

    def describe(self, repo: Repo, child_unit_count: int) -> RepositoryDetails:
        try:
            branches = self.local_git_repo_repository.get_branches(repo)
        except Exception:
            branches = []
        return RepositoryDetails(
            repository=repo,
            branches=branches,
            child_unit_count=child_unit_count,
        )
