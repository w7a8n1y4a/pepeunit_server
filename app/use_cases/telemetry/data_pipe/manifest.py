from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.devices.manifest.contract import FieldKey
from app.entities.devices.manifest.definition import FieldDeclaration
from app.entities.devices.unit_io import UnitIO
from app.use_cases.devices.io.manifest import (
    ManifestFields,
    ReadSelectedManifest,
)


class ReadDataPipeField:
    def __init__(
        self,
        *,
        manifest_fields: ManifestFields,
        read_selected_manifest: ReadSelectedManifest,
    ) -> None:
        self.manifest_fields = manifest_fields
        self.read_selected_manifest = read_selected_manifest

    def execute(self, unit_io: UnitIO) -> FieldDeclaration:
        section = (
            FieldKey.INPUT
            if unit_io.type == UnitIOTypeEnum.INPUT
            else FieldKey.OUTPUT
        )
        return self.manifest_fields.get_manifest_field(
            unit_io,
            section,
            *self.read_selected_manifest.execute(unit_io.unit_uuid),
        )
