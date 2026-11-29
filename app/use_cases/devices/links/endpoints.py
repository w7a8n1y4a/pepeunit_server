from app.entities.devices.manifest.compatibility import (
    UnitIOCompatibility,
    UnitIOCompatibilityResult,
)
from app.entities.devices.manifest.contract import FieldKey
from app.entities.devices.protocol import ReservedInputBaseTopic
from app.entities.devices.unit_io import UnitIO
from app.entities.identity.enums import AgentType, OwnershipType
from app.entities.shared.identifiers import NotFoundEntity, UuidEntity
from app.entities.telemetry.measurement import MeasurementUnits
from app.use_cases.devices.io.constraints import UnitIORestrictions
from app.use_cases.devices.io.manifest import (
    ManifestFields,
    ReadSelectedManifest,
)
from app.use_cases.devices.ports.unit_storage import UnitIOStore
from app.use_cases.devices.units.commands import LinkEndpoints
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.shared.validation.values import (
    is_valid_object,
    is_valid_uuid,
)


class ReadLinkEndpoints:
    def __init__(
        self,
        *,
        identity: RequestIdentity,
        unit_io_repository: UnitIOStore,
        unit_io_restrictions: UnitIORestrictions,
    ) -> None:
        self.identity = identity
        self.unit_io_repository = unit_io_repository
        self.unit_io_restrictions = unit_io_restrictions

    def execute(self, data: LinkEndpoints) -> tuple[UnitIO, UnitIO]:
        self.identity.authorization.check_access([AgentType.USER])
        output_uuid = is_valid_uuid(
            data.output_uuid, UuidEntity.UNIT_IO_OUTPUT
        )
        input_uuid = is_valid_uuid(data.input_uuid, UuidEntity.UNIT_IO_INPUT)
        output_node = self.unit_io_repository.get(output_uuid)
        is_valid_object(output_node, NotFoundEntity.UNIT_IO)
        self.unit_io_restrictions.is_valid_output_unit_io(output_node)
        self.identity.authorization.check_visibility(output_node)
        input_node = self.unit_io_repository.get(input_uuid)
        is_valid_object(input_node, NotFoundEntity.UNIT_IO)
        self.unit_io_restrictions.is_valid_input_unit_io(input_node)
        self.identity.authorization.check_visibility(input_node)
        if input_node.topic_name in ReservedInputBaseTopic:
            self.identity.authorization.check_ownership(
                input_node, [OwnershipType.CREATOR]
            )
        return (output_node, input_node)


class CompareLinkContracts:
    def __init__(
        self,
        *,
        manifest_fields: ManifestFields,
        read_selected_manifest: ReadSelectedManifest,
        units: MeasurementUnits,
    ) -> None:
        self.manifest_fields = manifest_fields
        self.read_selected_manifest = read_selected_manifest
        self.units = units

    def execute(
        self, output_node: UnitIO, input_node: UnitIO
    ) -> UnitIOCompatibilityResult:
        manifests = {
            unit_uuid: self.read_selected_manifest.execute(unit_uuid)
            for unit_uuid in dict.fromkeys(
                (output_node.unit_uuid, input_node.unit_uuid)
            )
        }
        output = self.manifest_fields.get_manifest_field(
            output_node, FieldKey.OUTPUT, *manifests[output_node.unit_uuid]
        )
        input_field = self.manifest_fields.get_manifest_field(
            input_node, FieldKey.INPUT, *manifests[input_node.unit_uuid]
        )
        return UnitIOCompatibility(self.units).check_link(output, input_field)
