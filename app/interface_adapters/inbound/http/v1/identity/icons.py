import uuid as uuid_pkg

from fastapi import APIRouter, Depends, Form, Response, status

from app.interface_adapters.inbound.http.dependencies import HttpUseCase
from app.interface_adapters.inbound.http.schemas.identity.icon import (
    IconRead,
    IconUpload,
)
from app.interface_adapters.outbound.documents.images.icon import IconImage
from app.use_cases.identity.icons.images import ReadIcon, UploadIcon

router = APIRouter()


@router.get("/{uuid}")
def get_icon(
    uuid: uuid_pkg.UUID, read_icon: ReadIcon = Depends(HttpUseCase(ReadIcon))
):
    icon = read_icon.execute(uuid)
    return Response(
        content=bytes(icon.image_bin),
        media_type="image/png",
        headers={
            "ETag": f'"{icon.image_hash}"',
            "Cache-Control": "public, max-age=31536000, immutable",
        },
    )


@router.post("", response_model=IconRead, status_code=status.HTTP_201_CREATED)
def upload_icon(
    data: IconUpload = Form(media_type="multipart/form-data"),
    upload_icon: UploadIcon = Depends(HttpUseCase(UploadIcon)),
):
    image = data.file.file.read(IconImage.MAX_BYTES + 1)
    icon = upload_icon.execute(data.entity_uuid, data.entity_type, image)
    return IconRead.model_validate(icon, from_attributes=True)
