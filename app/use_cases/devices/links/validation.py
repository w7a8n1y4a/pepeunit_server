from app.entities.devices.manifest.compatibility import (
    UnitIOCompatibilityResult,
)
from app.use_cases.devices.links.endpoints import (
    CompareLinkContracts,
    ReadLinkEndpoints,
)
from app.use_cases.devices.units.commands import LinkEndpoints


class CheckLinkCompatibility:
    def __init__(
        self,
        *,
        compare_link_contracts: CompareLinkContracts,
        read_link_endpoints: ReadLinkEndpoints,
    ) -> None:
        self.compare_link_contracts = compare_link_contracts
        self.read_link_endpoints = read_link_endpoints

    def execute(self, data: LinkEndpoints) -> UnitIOCompatibilityResult:
        return self.compare_link_contracts.execute(
            *self.read_link_endpoints.execute(data)
        )
