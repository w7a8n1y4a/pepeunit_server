from app.entities.devices.manifest.definition import (
    ManifestDictionary,
    ManifestRuleError,
    UnitDefinition,
)
from app.entities.identity.enums import AgentType
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.repositories.ports.worktrees import ManifestDocuments
from app.use_cases.shared.document import DocumentError, DocumentIssue
from app.use_cases.shared.errors import GitRepoError
from app.use_cases.shared.validation.content_size import is_valid_content_size


class PreviewManifest:
    def __init__(self, *, manifest_upload: ManifestUpload) -> None:
        self.manifest_upload = manifest_upload

    def execute(self, content: bytes) -> tuple[DocumentIssue, ...]:
        try:
            self.manifest_upload.parse(content)
        except GitRepoError as error:
            return (
                DocumentIssue(
                    path=(),
                    message=error.raw_message,
                    code=ErrorCode(error.error_code),
                ),
            )
        except ManifestRuleError as error:
            return (DocumentIssue(path=error.path, message=str(error)),)
        except DocumentError as error:
            return error.issues
        return ()


class PrepareManifestReadme:
    def __init__(
        self,
        *,
        identity: RequestIdentity | None,
        manifest_upload: ManifestUpload,
    ) -> None:
        self.identity = identity
        self.manifest_upload = manifest_upload

    def execute(self, content: bytes) -> UnitDefinition:
        self.identity.authorization.check_access([AgentType.USER])
        try:
            unit, _ = self.manifest_upload.parse(content)
        except (DocumentError, ManifestRuleError) as error:
            raise GitRepoError(
                str(error), code=ErrorCode.GIT_REPO_UNIT_MANIFEST_INVALID
            ) from None
        return unit


class ManifestUpload:
    MAX_UPLOAD_BYTES = 1024 * 1024

    def __init__(self, *, unit_manifest_repository: ManifestDocuments) -> None:
        self.unit_manifest_repository = unit_manifest_repository

    def parse(
        self, content: str | bytes
    ) -> tuple[UnitDefinition, ManifestDictionary]:
        source = (
            content.encode("utf-8") if isinstance(content, str) else content
        )
        is_valid_content_size(
            source,
            self.MAX_UPLOAD_BYTES,
            code=ErrorCode.GIT_REPO_UNIT_MANIFEST_TOO_LARGE,
            message=f"Unit manifest exceeds {self.MAX_UPLOAD_BYTES} bytes",
            error_type=GitRepoError,
        )
        unit, dictionary = self.unit_manifest_repository.read_manifest(source)
        unit.validate_search(dictionary)
        unit.resolve_fields(dictionary)
        unit.validate_fields(dictionary)
        return (unit, dictionary)
