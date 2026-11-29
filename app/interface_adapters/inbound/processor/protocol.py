import json

from pydantic import TypeAdapter

from app.interface_adapters.inbound.processor.schemas import (
    SnapshotManifestSource,
    UnitVersionSelectionDocument,
)
from app.use_cases.telemetry.snapshot.selection import (
    ResolveProcessorManifests,
    SelectProcessorCommits,
)


class MessageProcessorProtocol:
    def __init__(
        self,
        *,
        select_commits: SelectProcessorCommits,
        resolve_manifests: ResolveProcessorManifests,
    ) -> None:
        self.select_commits = select_commits
        self.resolve_manifests = resolve_manifests

    def respond(self, body: bytes, *, manifests: bool) -> str:
        if manifests:
            sources = TypeAdapter(list[SnapshotManifestSource]).validate_json(
                body
            )
            result = self.resolve_manifests.execute(
                [source.content for source in sources]
            )
        else:
            units = TypeAdapter(
                list[UnitVersionSelectionDocument]
            ).validate_json(body)
            result = self.select_commits.execute(
                [unit.to_selection() for unit in units]
            )
        return json.dumps(result, allow_nan=False)
