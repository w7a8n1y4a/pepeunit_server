from fastapi import APIRouter, Depends, UploadFile
from starlette.responses import PlainTextResponse

from app.entities.shared.error_codes import ErrorCode
from app.interface_adapters.inbound.http.dependencies import HttpUseCase
from app.interface_adapters.inbound.http.schemas.devices.manifest_validation import (
    UnitManifestValidationErrorRead,
)
from app.interface_adapters.inbound.presenters.unit_manifest_readme import (
    UnitManifestReadme,
)
from app.use_cases.devices.manifest.preparation import (
    ManifestUpload,
    PrepareManifestReadme,
    PreviewManifest,
)

router = APIRouter()


@router.post("/validate", response_model=list[UnitManifestValidationErrorRead])
def validate(
    file: UploadFile,
    preview_manifest: PreviewManifest = Depends(HttpUseCase(PreviewManifest)),
) -> list[UnitManifestValidationErrorRead]:
    content = file.file.read(ManifestUpload.MAX_UPLOAD_BYTES + 1)
    return [
        UnitManifestValidationErrorRead(
            path=list(issue.path),
            message=issue.message,
            error_code=int(
                issue.code or ErrorCode.GIT_REPO_UNIT_MANIFEST_INVALID
            ),
        )
        for issue in preview_manifest.execute(content)
    ]


@router.post("/readme", response_class=PlainTextResponse)
def readme(
    file: UploadFile,
    prepare_manifest_readme: PrepareManifestReadme = Depends(
        HttpUseCase(PrepareManifestReadme)
    ),
) -> PlainTextResponse:
    content = file.file.read(ManifestUpload.MAX_UPLOAD_BYTES + 1)
    return PlainTextResponse(
        UnitManifestReadme(
            prepare_manifest_readme.execute(content)
        ).generate(),
        media_type="text/markdown",
    )
