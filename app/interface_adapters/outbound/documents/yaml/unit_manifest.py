from importlib.resources import files

from app.entities.devices.manifest.contract import (
    FieldKey,
    ManifestContractVersion,
    SchemaFileName,
)
from app.entities.devices.manifest.definition import (
    ManifestDictionary,
    UnitDefinition,
)
from app.interface_adapters.outbound.documents import unit_manifest
from app.interface_adapters.outbound.documents.yaml.base import (
    BaseYamlRepository,
)
from app.interface_adapters.outbound.documents.yaml.schemas.unit_manifest import (
    DictionaryManifestDocument,
    ManifestContractHeader,
    UnitManifestDocument,
)


class UnitManifestRepository(BaseYamlRepository):
    def read_manifest(
        self, content: bytes
    ) -> tuple[UnitDefinition, ManifestDictionary]:
        document = self.load_yaml(content, UnitManifestDocument)
        header = self.validate_model(
            ManifestContractHeader, document, extra="ignore"
        )
        UnitDefinition.require_choice(
            header.contract_version,
            ManifestContractVersion,
            (FieldKey.CONTRACT_VERSION,),
        )
        contract = ManifestContractVersion(header.contract_version)
        dictionary = self.get_dictionary(contract)
        unit = self.validate_model(UnitManifestDocument, document)
        return unit.to_entity(), dictionary

    def get_dictionary(
        self, contract_version: ManifestContractVersion
    ) -> ManifestDictionary:
        source = files(unit_manifest).joinpath(
            contract_version.value, SchemaFileName.DICTIONARY.value
        )
        document = self.load_yaml(
            source.read_bytes(), DictionaryManifestDocument
        )
        dictionary = self.validate_model(DictionaryManifestDocument, document)
        if dictionary.contract_version != contract_version:
            msg = f"Dictionary {source} must declare contract_version {contract_version}"
            raise RuntimeError(msg)
        return dictionary.to_entity()
