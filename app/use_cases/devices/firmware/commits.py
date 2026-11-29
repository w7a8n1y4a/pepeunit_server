from app.entities.devices.firmware import FirmwareSelection
from app.entities.repositories.repository import Repo
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.repositories.ports.worktrees import (
    GitRevision,
    GitRevisions,
)
from app.use_cases.repositories.shared.location import LocalGitProject
from app.use_cases.shared.errors import GitRepoError


class FindFirmwareCommit:
    def __init__(self, revisions: GitRevisions) -> None:
        self.revisions = revisions

    def execute(
        self, repo: Repo | LocalGitProject, selection: FirmwareSelection
    ) -> tuple[str, str | None]:
        pinned = None
        if not selection.is_auto_update_unit:
            pinned = selection.target_commit or ""
        revision = GitRevision(
            branch=selection.target_branch,
            pinned_commit=pinned,
            tags_only=selection.is_only_tag_update
            or selection.is_compilable_unit,
        )
        commit, tag = self.revisions.select_revision(repo, revision)
        self.require_release_tag(selection, commit, tag)
        return commit, tag

    @staticmethod
    def require_release_tag(
        selection: FirmwareSelection, commit: str, tag: str | None
    ) -> None:
        if selection.is_compilable_unit and tag is None:
            msg = f"Commit {commit} without Tag"
            raise GitRepoError(msg, code=ErrorCode.GIT_REPO_COMMIT_WITHOUT_TAG)
