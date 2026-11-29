import io

from PIL import Image


class IconImage:
    @staticmethod
    def png(size: int = 192, color: str = "#e13254") -> bytes:
        buffer = io.BytesIO()
        Image.new("RGB", (size, size), color).save(buffer, "PNG")
        return buffer.getvalue()

    @staticmethod
    def upload(entity_type: str, uuid: str, content: bytes) -> dict:
        return {
            "data": {"entity_type": entity_type, "entity_uuid": uuid},
            "files": {"file": ("icon.png", content, "image/png")},
        }
