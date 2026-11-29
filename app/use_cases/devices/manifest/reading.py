from app.entities.devices.firmware_contract import StaticRepoFileName
from app.entities.devices.manifest.definition import (
    ManifestDictionary,
    ManifestRuleError,
    UnitDefinition,
)
from app.entities.repositories.repository import Repo
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.devices.manifest.preparation import ManifestUpload
from app.use_cases.repositories.ports.worktrees import GitWorktrees
from app.use_cases.shared.document import DocumentError
from app.use_cases.shared.errors import GitRepoError


class ReadCommittedManifest:
    def __init__(
        self,
        *,
        git_repo_repository: GitWorktrees,
        parse_repository_manifest: ParseRepositoryManifest,
    ) -> None:
        self.git_repo_repository = git_repo_repository
        self.parse_repository_manifest = parse_repository_manifest

    def execute(
        self, repo: Repo, selected_commit: str
    ) -> tuple[UnitDefinition, ManifestDictionary]:
        content = self.git_repo_repository.get_file_bytes(
            repo, selected_commit, StaticRepoFileName.UNIT_MANIFEST.value
        )
        return self.parse_repository_manifest.execute(content)


class ParseRepositoryManifest:
    def __init__(self, *, manifest_upload: ManifestUpload) -> None:
        self.manifest_upload = manifest_upload

    def execute(
        self, content: bytes
    ) -> tuple[UnitDefinition, ManifestDictionary]:
        try:
            return self.manifest_upload.parse(content)
        except (DocumentError, ManifestRuleError) as error:
            raise GitRepoError(
                str(error), code=ErrorCode.GIT_REPO_UNIT_MANIFEST_INVALID
            ) from error
